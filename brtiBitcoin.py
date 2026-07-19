"""
brtibitcoin.py
========================================
BRTI (CF Benchmarks) Price Scraper + Scheduler — TRUE 1-SECOND POLLING
- Launches ONE browser/page at the start of each active window pair
- Re-reads the price element every 1s from the SAME live page
- Feeds BOTH the 15-min and 1-hour strategy containers on every tick
- The window leading into each hour's close (:54-:59) is widened so the
  1-hour strategy's volatility estimator has enough tick history built up
  (strat.hourly.volWindowSeconds=300 needs ~5 min of ticks) before its
  actual entry window opens at :58:30
- Closes the browser cleanly when the window ends

Requirements:
    pip install playwright requests schedule
    playwright install chromium

Usage:
    python brtibitcoin.py
"""

import time
import threading
import requests
import schedule
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from playwright.sync_api import sync_playwright

# ── CONFIG ──────────────────────────────────────────────────────────────────
# One endpoint per strategy container - both get every price tick.
SPRING_ENDPOINTS = [
    "http://localhost:8081/api/btc-price",  # bit15-15min
    "http://localhost:8082/api/btc-price",  # bit15-1hour
]
POLL_INTERVAL   = 1

# 15-min-only pairs (unchanged) + a widened pre-close block (54-59) so the
# hourly strategy's vol estimator has ~5 min of ticks before its :58:30 entry window.
ACTIVE_MINUTES  = {13, 14, 28, 29, 43, 44, 54, 55, 56, 57, 58, 59}
FIRST_MINUTES   = {13, 28, 43, 54}   # start of each contiguous block
SECOND_MINUTES  = {14, 29, 44, 59}   # kept for reference/logging only

BRTI_URL        = "https://www.cfbenchmarks.com/data/indices/BRTI"
ET              = ZoneInfo("America/New_York")
PRICE_SELECTOR  = "span.text-sm.font-semibold.tabular-nums"
PRICE_SELECTOR  = "span.text-sm.font-semibold.tabular-nums"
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


def post_to_spring(price: float):
    """
    Posts the same price tick to every configured endpoint independently -
    one endpoint failing (e.g. a container restarting) shouldn't block
    delivery to the other.
    """
    timestamp = datetime.now(timezone.utc).isoformat()
    for endpoint in SPRING_ENDPOINTS:
        payload = {
            "price": price,
            "timestamp": timestamp,
            "source": "cfbenchmarks-brti",
        }
        try:
            resp = requests.post(endpoint, json=payload, timeout=5)
            print(f"[{now()}] ✓ Posted ${price:,.2f} → {endpoint} ({resp.status_code})")
        except Exception as e:
            print(f"[{now()}] ✗ POST to {endpoint} failed: {e}")


# ── Persistent browser session ───────────────────────────────────────────────

class BrowserSession:
    """
    One browser/page held open for the full active window.
    Re-reading from a live page is ~tens of ms — what makes true 1s polling possible.
    """
    def __init__(self):
        self._playwright = None
        self._browser    = None
        self._page       = None
        self._open       = False
        self._lock       = threading.Lock()   # prevents concurrent reads on same page

    def open(self):
        if self._open:
            return
        try:
            self._playwright = sync_playwright().start()
            self._browser = self._playwright.chromium.launch(headless=True)
            context = self._browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                )
            )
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
        if not self._lock.acquire(blocking=False):
            print(f"[{now()}] ⏳ Previous read still in flight, skipping tick")
            return None
        try:
            price_text = self._page.locator(PRICE_SELECTOR).first.text_content(timeout=3000)
            return float(price_text.replace("$", "").replace(",", "").strip())
        except Exception as e:
            print(f"[{now()}] ⚠ Read error: {e}")
            return None
        finally:
            self._lock.release()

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


# ── Polling loop ──────────────────────────────────────────────────────────────
# ── Polling loop ──────────────────────────────────────────────────────────────

_window_thread  = None
_running        = False
_lifecycle_lock = threading.Lock()


def polling_loop():
    """
    Opens the browser once, then reads price every POLL_INTERVAL seconds
    for the entire contiguous active block, then closes the browser.
    """
    global _running

    with _lifecycle_lock:
        if _running:
            return   # another thread already owns this window
        _running = True

    session.open()
    if not session.is_open:
        with _lifecycle_lock:
            _running = False
        return

    while True:
        # Exit when we've left the active window entirely
        if datetime.now().minute not in ACTIVE_MINUTES:
            break

        price = session.read_price()
        if price is not None:
            print(f"[{now()}] 💰 BRTI: ${price:,.2f}")
            post_to_spring(price)

        # Sleep in 0.1s increments so we react quickly when the window ends
        for _ in range(int(POLL_INTERVAL * 10)):
            if datetime.now().minute not in ACTIVE_MINUTES:
                break
            time.sleep(0.1)

    session.close()
    with _lifecycle_lock:
        _running = False
    print(f"[{now()}] ■ Active window ended")


def maybe_start_window():
    """Starts the polling loop at :00 of any active minute if not already running."""
    global _window_thread
    minute = datetime.now().minute

    if minute not in ACTIVE_MINUTES:
        return

    with _lifecycle_lock:
        already_running = _running
    if not already_running:
        print(f"[{now()}] ▶ Active window started")
        _window_thread = threading.Thread(target=polling_loop, daemon=True)
        _window_thread.start()


# ── Main ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 50)
    print("  BRTI (CF Benchmarks) Scraper — true 1s polling")
    print(f"  Active at minutes: {sorted(ACTIVE_MINUTES)}")
    print(f"  First minutes    : {sorted(FIRST_MINUTES)} (start at :00)")
    print(f"  Second minutes   : {sorted(SECOND_MINUTES)} (start at :00)")
    print(f"  Poll interval    : {POLL_INTERVAL}s")
    print(f"  Spring endpoints : {SPRING_ENDPOINTS}")
    print("=" * 50)

    schedule.every().minute.at(":00").do(maybe_start_window)

    # Catch the case where the script starts mid-window
    maybe_start_window()

    print(f"[{now()}] Scheduler running — press Ctrl+C to stop\n")
    while True:
        schedule.run_pending()
        time.sleep(0.5)