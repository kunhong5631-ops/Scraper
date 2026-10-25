"""
brtibitcoin.py
========================================
BRTI (CF Benchmarks) Price Scraper — CONTINUOUS, 1-SECOND POLLING
- Fetches every second of every minute (ACTIVE_MINUTES = all 60 minutes)
- Holds ONE browser/page open and re-reads the price element every 1s
- Pushes each tick over PERSISTENT WebSocket connections to:
    8081  bit15            (production ApplyStrat)
    8085  bit15-demo-yolo  (demo ApplyStrat)
- Self-healing: reloads the browser if the page freezes, reads keep failing,
  or the readings stop making sense. A suspect tick is never sent.
- Recycles the browser every BROWSER_RECYCLE_EVERY seconds to avoid memory creep.

Requirements:
    pip install playwright websocket-client
    playwright install chromium

Usage:
    python brtibitcoin.py            # run the scraper
    python brtibitcoin.py --sniff    # list the page's own WebSocket/XHR feeds
"""

import json
import os
import queue
import signal
import sys
import time
import threading
import websocket  # pip install websocket-client
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from playwright.sync_api import sync_playwright

# ── CONFIG ──────────────────────────────────────────────────────────────────
# Comma-separated, overridable via the SPRING_WS_ENDPOINTS env var. Needed in Docker,
# where 127.0.0.1 is the scraper container itself, not your other containers.
SPRING_WS_ENDPOINTS = [
    u.strip() for u in os.environ.get(
        "SPRING_WS_ENDPOINTS",
        # "ws://127.0.0.1:8081/ws/btc-price,"   # bit15 (production ApplyStrat)
        # "ws://127.0.0.1:8085/ws/btc-price",   # bit15-demo-yolo (demo ApplyStrat)
    ).split(",") if u.strip()
]
POLL_INTERVAL      = 1

# Fetch/send during every minute of every hour (continuous).
# To go back to windows only, use e.g. {13, 14, 28, 29, 43, 44, 58, 59}.
ACTIVE_MINUTES = set(range(60))
# Open the browser + sockets this many seconds BEFORE a window so the first tick
# lands right at :00. Only matters when ACTIVE_MINUTES isn't all 60 minutes.
PREWARM_SECONDS    = 10

WS_CONNECT_TIMEOUT = 5     # seconds to wait when opening a socket
WS_SEND_TIMEOUT    = 3     # seconds to wait on a send before treating it as dead
WS_RECONNECT_DELAY = 2     # seconds between reconnect attempts
WS_QUEUE_SIZE      = 1     # only the newest price matters; stale ticks are replaced
WS_ERR_LOG_EVERY   = 30    # repeat connect-failure logs at most this often (seconds)

# Page health
FROZEN_AFTER             = 15    # seconds with an unchanged price => page is stale
MAX_READ_FAILS           = 5     # consecutive failed reads => reopen browser
MAX_JUMP_PCT             = 1.0   # reject a reading that moves more than this % ...
JUMP_BASELINE_MAX_AGE    = 60    # ... from a good reading no older than this (seconds)
MAX_CONSECUTIVE_REJECTS  = 10    # this many rejects in a row => reopen browser
BROWSER_RECYCLE_EVERY    = 3600  # seconds; reopen the page this often (0 = never)

SUMMARY_EVERY      = 30    # seconds between status summary lines

BRTI_URL        = "https://www.cfbenchmarks.com/data/indices/BRTI"
ET              = ZoneInfo("America/New_York")
PRICE_SELECTOR  = "span.text-sm.font-semibold.tabular-nums"
USER_AGENT      = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)
# ─────────────────────────────────────────────────────────────────────────────


def get_latest_15min_ticker() -> str:
    now_et = datetime.now(ET)
    minute = now_et.minute
    next_minute = ((minute // 15) + 1) * 15
    if next_minute == 60:
        target = (now_et + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    else:
        target = now_et.replace(minute=next_minute, second=0, microsecond=0)
    formatted = target.strftime("%y%b%d%H%M").upper()
    return f"KXBTC15M-{formatted}"


def get_latest_1hr_ticker() -> str:
    now_et = datetime.now(ET)
    target = (now_et + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    formatted = target.strftime("%y%b%d%H").upper()
    return f"KXBTCD-{formatted}"


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


# ── WebSocket senders ─────────────────────────────────────────────────────────

class EndpointSender(threading.Thread):
    """
    Owns ONE persistent WebSocket connection to ONE endpoint.
    Runs in its own thread with a 1-slot queue so a slow/down endpoint can
    never block the polling loop or the other endpoint, and only the newest
    tick is ever waiting to be sent. Reconnects automatically.
    """
    def __init__(self, url: str):
        super().__init__(daemon=True, name=f"ws-sender-{url}")
        self.url        = url
        self.sent       = 0
        self.failed     = 0
        self.connected  = False
        self._queue     = queue.Queue(maxsize=WS_QUEUE_SIZE)
        self._stop_event = threading.Event()
        self._ws        = None
        self._last_err_log = float("-inf")

    @property
    def label(self) -> str:
        return self.url.split("//", 1)[-1].split("/")[0]   # host:port

    def send(self, message: str):
        """Non-blocking enqueue; replaces the waiting tick if the queue is full."""
        try:
            self._queue.put_nowait(message)
        except queue.Full:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(message)
            except queue.Full:
                pass

    def _connect(self) -> bool:
        try:
            self._ws = websocket.create_connection(
                self.url,
                timeout=WS_CONNECT_TIMEOUT,
                http_no_proxy=["localhost", "127.0.0.1"],  # ignore HTTP(S)_PROXY env for local hosts
            )
            self._ws.settimeout(WS_SEND_TIMEOUT)
            self.connected = True
            print(f"[{now()}] 🔌 Connected → {self.url}")
            return True
        except Exception as e:
            self.connected = False
            self._ws = None
            t = time.monotonic()
            if t - self._last_err_log >= WS_ERR_LOG_EVERY:
                self._last_err_log = t
                print(f"[{now()}] ✗ WS connect to {self.url} failed: {type(e).__name__}: {e}")
            return False

    def _disconnect(self):
        self.connected = False
        if self._ws is not None:
            try:
                self._ws.close()
            except Exception:
                pass
            self._ws = None

    def run(self):
        while not self._stop_event.is_set():
            if self._ws is None and not self._connect():
                self._stop_event.wait(WS_RECONNECT_DELAY)
                continue

            try:
                message = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                self._ws.send(message)
                self.sent += 1
            except Exception as e:
                self.failed += 1
                print(f"[{now()}] ✗ WS send to {self.url} failed: {type(e).__name__}: {e} (will reconnect)")
                self._disconnect()

        self._disconnect()

    def stop(self):
        self._stop_event.set()


_senders: list[EndpointSender] = []


def start_senders():
    global _senders
    _senders = [EndpointSender(url) for url in SPRING_WS_ENDPOINTS]
    for s in _senders:
        s.start()


def stop_senders():
    global _senders
    for s in _senders:
        s.stop()
    for s in _senders:
        s.join(timeout=3)
    _senders = []


def post_to_spring(price: float):
    """Hands the same tick to every endpoint's sender; each delivers independently."""
    message = json.dumps({
        "price": price,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "cfbenchmarks-brti",
    })
    for s in _senders:
        s.send(message)


# ── Persistent browser session ───────────────────────────────────────────────

class BrowserSession:
    """One browser/page held open; re-reading a live page takes ~tens of ms."""
    def __init__(self):
        self._playwright = None
        self._browser    = None
        self._page       = None
        self._open       = False

    def open(self):
        if self._open:
            return
        try:
            self._playwright = sync_playwright().start()
            self._browser = self._playwright.chromium.launch(
                headless=True,
                args=["--disable-dev-shm-usage"],   # container /dev/shm is tiny by default
            )
            context = self._browser.new_context(user_agent=USER_AGENT)
            self._page = context.new_page()
            self._page.route(
                "**/*.{png,jpg,jpeg,gif,svg,woff,woff2}",
                lambda route: route.abort()
            )
            self._page.route(
                "**/{analytics,tracking,segment,hotjar,intercom}**",
                lambda route: route.abort()
            )
            self._page.goto(BRTI_URL, wait_until="domcontentloaded", timeout=40000)
            self._page.wait_for_timeout(3000)   # let initial price render
            self._open = True
            print(f"[{now()}] 🌐 Browser session opened")
        except Exception as e:
            print(f"[{now()}] ⚠ Failed to open browser session: {e}")
            self.close()

    def read_price(self) -> float | None:
        if not self._open or self._page is None:
            return None
        try:
            price_text = self._page.locator(PRICE_SELECTOR).first.text_content(timeout=3000)
            return float(price_text.replace("$", "").replace(",", "").strip())
        except Exception as e:
            print(f"[{now()}] ⚠ Read error: {e}")
            return None

    def close(self):
        if self._browser:
            try:
                self._browser.close()
            except Exception:
                pass
        if self._playwright:
            try:
                self._playwright.stop()
            except Exception:
                pass
        self._browser    = None
        self._page       = None
        self._playwright = None
        if self._open:
            print(f"[{now()}] 🛑 Browser session closed")
        self._open = False

    @property
    def is_open(self) -> bool:
        return self._open


session = BrowserSession()


# ── Active-window scheduling ──────────────────────────────────────────────────

def in_window() -> bool:
    return datetime.now().minute in ACTIVE_MINUTES


def next_window_start() -> datetime:
    """Start (:00) of the next active minute strictly after now."""
    t = datetime.now().replace(second=0, microsecond=0)
    for k in range(1, 61):
        candidate = t + timedelta(minutes=k)
        if candidate.minute in ACTIVE_MINUTES:
            return candidate
    raise ValueError("ACTIVE_MINUTES is empty")


def sleep_until(target: datetime):
    while True:
        remaining = (target - datetime.now()).total_seconds()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 1.0))


def status_line(last_good, ticks: int) -> str:
    status = " | ".join(
        f"{s.label} {'✓' if s.connected else '✗'} sent={s.sent} fail={s.failed}"
        for s in _senders
    )
    shown = f"${last_good:,.2f}" if last_good is not None else "n/a"
    return f"last {shown} | {ticks} ticks | {status}"


# ── One active window ─────────────────────────────────────────────────────────

def run_window(window_start: datetime):
    """
    Warm up (sockets + browser), hold until window_start, then poll every
    POLL_INTERVAL seconds while the current minute is active. With all 60
    minutes active this runs until the process is stopped.
    """
    start_senders()          # sockets connect while the browser loads
    session.open()

    # Nothing is read or sent before the window opens (no-op if already inside it)
    sleep_until(window_start)
    print(f"[{now()}] ▶ Active window started")

    mono = time.monotonic
    last_price   = None      # last raw reading (freeze detection)
    last_change  = mono()    # when the raw reading last changed
    last_good    = None      # last reading that passed the sanity check
    last_good_t  = 0.0
    fails        = 0
    rejects      = 0
    ticks_sent   = 0         # since last summary
    window_ticks = 0         # whole window
    last_summary = mono()
    opened_at    = mono()    # when the browser was last (re)opened
    next_tick    = mono()

    try:
        while in_window():
            price = session.read_price()
            valid = False

            if price is None:
                fails += 1
            else:
                fails = 0
                if price != last_price:
                    last_price, last_change = price, mono()

                # Sanity check: reject readings that jump implausibly from a recent good one
                baseline_fresh = last_good is not None and (mono() - last_good_t) < JUMP_BASELINE_MAX_AGE
                if baseline_fresh and abs(price - last_good) / last_good * 100 > MAX_JUMP_PCT:
                    rejects += 1
                    print(f"[{now()}] ⚠ Rejected ${price:,.2f} "
                          f"(>{MAX_JUMP_PCT}% from last good ${last_good:,.2f}) [{rejects} in a row]")
                else:
                    rejects = 0
                    last_good, last_good_t = price, mono()
                    valid = True

            # Health: decide whether the page needs a fresh start
            reason = None
            if fails >= MAX_READ_FAILS:
                reason = f"{fails} failed reads"
            elif mono() - last_change > FROZEN_AFTER:
                reason = f"price unchanged for {FROZEN_AFTER}s (page frozen)"
            elif rejects >= MAX_CONSECUTIVE_REJECTS:
                reason = f"{rejects} implausible readings in a row"
            elif BROWSER_RECYCLE_EVERY and mono() - opened_at > BROWSER_RECYCLE_EVERY:
                reason = f"scheduled recycle after {BROWSER_RECYCLE_EVERY}s"

            if reason:
                print(f"[{now()}] ♻ Reopening browser: {reason}")
                session.close()
                session.open()
                opened_at = mono()
                last_price, last_change = None, mono()
                fails = rejects = 0
                next_tick = mono()           # restart cadence; never send this round
            elif valid:
                post_to_spring(price)
                ticks_sent += 1
                window_ticks += 1

            # Periodic summary (failures are logged immediately where they happen)
            if mono() - last_summary >= SUMMARY_EVERY:
                print(f"[{now()}] 📊 {status_line(last_good, ticks_sent)} (last {SUMMARY_EVERY}s)")
                ticks_sent = 0
                last_summary = mono()

            # Fixed cadence: schedule against a deadline so read/send time doesn't drift.
            # If a cycle ran long, skip missed ticks rather than bursting to catch up.
            next_tick += POLL_INTERVAL
            t = mono()
            if next_tick <= t:
                next_tick = t + POLL_INTERVAL
            time.sleep(max(0.0, next_tick - mono()))
    finally:
        print(f"[{now()}] ■ Active window ended — {status_line(last_good, window_ticks)} (whole window)")
        session.close()
        stop_senders()


# ── Main loop ─────────────────────────────────────────────────────────────────

def run():
    try:
        while True:
            if in_window():
                window_start = datetime.now()          # inside a window: go now
            else:
                window_start = next_window_start()
                print(f"[{now()}] ⏳ Idle — next window at {window_start:%H:%M}:00")
                sleep_until(window_start - timedelta(seconds=PREWARM_SECONDS))
            run_window(window_start)
    except KeyboardInterrupt:
        print(f"\n[{now()}] Stopping…")


# ── Sniff mode: find the page's own data feed (for a faster, layout-proof source) ──

def sniff(seconds: int = 30):
    """
    Loads the BRTI page and prints every WebSocket it opens (plus the first few
    frames) and every fetch/XHR URL. Look for the one carrying the BRTI price.
    """
    print(f"Sniffing {BRTI_URL} for {seconds}s…\n")
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_context(user_agent=USER_AGENT).new_page()

        def on_ws(ws):
            print(f"[WS ] opened {ws.url}")
            seen = {"n": 0}

            def on_frame(payload):
                if seen["n"] < 5:
                    seen["n"] += 1
                    text = payload if isinstance(payload, str) else repr(payload)
                    print(f"[WS ] {ws.url} frame {seen['n']}: {text[:300]}")

            ws.on("framereceived", on_frame)

        def on_response(r):
            if r.request.resource_type in ("fetch", "xhr"):
                print(f"[HTTP] {r.request.resource_type} {r.status} {r.url}")

        page.on("websocket", on_ws)
        page.on("response", on_response)
        page.goto(BRTI_URL, wait_until="domcontentloaded", timeout=40000)
        page.wait_for_timeout(seconds * 1000)
        browser.close()


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if "--sniff" in sys.argv:
        sniff()
        sys.exit(0)

    continuous = len(ACTIVE_MINUTES) == 60
    print("=" * 50)
    print("  BRTI (CF Benchmarks) Scraper — 1s polling (WebSocket)")
    if continuous:
        print("  Active minutes   : ALL (continuous)")
    else:
        print(f"  Active minutes   : {sorted(ACTIVE_MINUTES)} (prewarm {PREWARM_SECONDS}s)")
    print(f"  Poll interval    : {POLL_INTERVAL}s")
    print(f"  WS endpoints     : {SPRING_WS_ENDPOINTS}")
    print(f"  Frozen after     : {FROZEN_AFTER}s unchanged")
    print(f"  Max jump         : {MAX_JUMP_PCT}% vs last good (within {JUMP_BASELINE_MAX_AGE}s)")
    print(f"  Browser recycle  : {'every ' + str(BROWSER_RECYCLE_EVERY) + 's' if BROWSER_RECYCLE_EVERY else 'off'}")
    print("=" * 50)

    def _on_sigterm(signum, frame):
        raise KeyboardInterrupt      # `docker stop` => same clean shutdown as Ctrl+C

    signal.signal(signal.SIGTERM, _on_sigterm)

    print(f"[{now()}] Running — press Ctrl+C to stop\n")
    run()