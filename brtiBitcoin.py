"""
brtibitcoin.py
========================================
BRTI (CF Benchmarks) Price Scraper + Scheduler — TRUE 1-SECOND POLLING
- Launches ONE browser/page at the start of the active minute (59)
- Re-reads the price element every second from the SAME live page
  (no repeated browser launches — that's what made 1s polling impossible before)
- Closes the browser cleanly when the active minute ends
- POSTs each price to your Spring REST endpoint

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
SPRING_ENDPOINT = "http://localhost:8080/api/btc-price"
POLL_INTERVAL   = 2
ACTIVE_MINUTES  = {59}
BRTI_URL        = "https://www.cfbenchmarks.com/data/indices/BRTI"
ET              = ZoneInfo("America/New_York")
PRICE_SELECTOR  = "span.text-sm.font-semibold.tabular-nums"
# ─────────────────────────────────────────────────────────────────────────────


def get_latest_ticker() -> str:
    """
    Replicates the Java latestBtc15MinEventTicker() logic exactly.
    Kept only for the `ticker` field in the POST payload.
    """
    now_et = datetime.now(ET)
    minute = now_et.minute
    next_minute = ((minute // 15) + 1) * 15

    if next_minute == 60:
        target = (now_et + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    else:
        target = now_et.replace(minute=next_minute, second=0, microsecond=0)

    formatted = target.strftime("%y%b%d%H%M").upper()
    return f"KXBTC15M-{formatted}"


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


def post_to_spring(price: float):
    """POST the price to your Spring REST endpoint."""
    payload = {
        "price": price,
        "ticker": get_latest_ticker(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "cfbenchmarks-brti",
    }
    try:
        resp = requests.post(SPRING_ENDPOINT, json=payload, timeout=5)
        print(f"[{now()}] ✓ Posted ${price:,.2f} → {resp.status_code}")
    except Exception as e:
        print(f"[{now()}] ✗ POST failed: {e}")


# ── Persistent browser session ───────────────────────────────────────────────

class BrowserSession:
    """
    Holds one live browser/page open for the duration of an active window.
    Re-reading the price from an already-loaded page is fast (~tens of ms),
    which is what makes true 1-second polling possible.
    """
    def __init__(self):
        self._playwright = None
        self._browser = None
        self._page = None
        self._open = False
        self._lock = threading.Lock()  # prevents overlapping reads on the same page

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
            self._page.wait_for_timeout(3000)  # let initial price render

            self._open = True
            print(f"[{now()}] 🌐 Browser session opened for active window")
        except Exception as e:
            print(f"[{now()}] ⚠ Failed to open browser session: {e}")
            self.close()

    def read_price(self) -> float | None:
        if not self._open or self._page is None:
            return None
        if not self._lock.acquire(blocking=False):
            # A previous read is still in flight — skip this tick rather than stack up
            print(f"[{now()}] ⏳ Previous read still running, skipping this tick")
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
        self._browser = None
        self._page = None
        self._playwright = None
        if self._open:
            print(f"[{now()}] 🛑 Browser session closed")
        self._open = False

    @property
    def is_open(self) -> bool:
        return self._open


session = BrowserSession()


# ── Polling loop ──────────────────────────────────────────────────────────────

_window_thread = None
_running = False
_lifecycle_lock = threading.Lock()  # guards window start/stop from racing


def polling_loop():
    """
    Runs for the duration of the active minute:
    open browser once, read price every POLL_INTERVAL seconds,
    close browser when the minute ends.
    """
    global _running

    with _lifecycle_lock:
        if _running:
            return  # another thread already owns the window
        _running = True

    session.open()
    if not session.is_open:
        with _lifecycle_lock:
            _running = False
        return

    while True:
        with _lifecycle_lock:
            if not _running or datetime.now().minute not in ACTIVE_MINUTES:
                break

        price = session.read_price()
        if price is not None:
            print(f"[{now()}] 💰 BRTI: ${price:,.2f}")
            # post_to_spring(price)

        # Sleep in small increments so we exit promptly when the window ends
        for _ in range(int(POLL_INTERVAL * 10)):
            with _lifecycle_lock:
                still_running = _running and datetime.now().minute in ACTIVE_MINUTES
            if not still_running:
                break
            time.sleep(0.1)

    session.close()
    with _lifecycle_lock:
        _running = False
    print(f"[{now()}] ■ Active window ended")


def maybe_start_window():
    """Called by the scheduler — starts the polling loop if not already running."""
    global _window_thread
    minute = datetime.now().minute

    if minute in ACTIVE_MINUTES:
        with _lifecycle_lock:
            already_running = _running
        if not already_running:
            print(f"[{now()}] ▶ Active window started")
            _window_thread = threading.Thread(target=polling_loop, daemon=True)
            _window_thread.start()
    # else: outside active window — nothing to do, no log spam


# ── Main ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 50)
    print("  BRTI (CF Benchmarks) Scraper — true 1s polling")
    print(f"  Active at minutes: {sorted(ACTIVE_MINUTES)}")
    print(f"  Poll interval    : {POLL_INTERVAL}s")
    print(f"  Spring endpoint  : {SPRING_ENDPOINT}")
    print("=" * 50)

    # Check at the top of every minute whether to start the window
    schedule.every().minute.at(":00").do(maybe_start_window)

    # Catch the case where the script starts mid-window
    maybe_start_window()

    print(f"[{now()}] Scheduler running — press Ctrl+C to stop\n")
    while True:
        schedule.run_pending()
        time.sleep(0.5)