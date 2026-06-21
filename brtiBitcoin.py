"""
brtibitcoin.py
========================================
BRTI (CF Benchmarks) Price Scraper + Scheduler
- Scrapes the BRTI price from CF Benchmarks every 7 seconds
- Active windows: the 2 minutes before each 15-min mark
  First minute fires at :30, then every 7s
  Second minute fires at :00, then every 7s
- POSTs the price to your Spring REST endpoint

Requirements:
    pip install playwright requests schedule
    playwright install chromium

Usage:
    python brtiBitcoin.py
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
POLL_INTERVAL   = 7
ACTIVE_MINUTES  = {13, 14, 28, 29, 43, 44, 58, 59}
FIRST_MINUTES   = {13, 28, 43, 58}   # start at :30 of this minute
SECOND_MINUTES  = {14, 29, 44, 59}   # start at :00 of this minute
BRTI_URL        = "https://www.cfbenchmarks.com/data/indices/BRTI"
ET              = ZoneInfo("America/New_York")
# ─────────────────────────────────────────────────────────────────────────────


def get_latest_ticker() -> str:
    """
    Replicates the Java latestBtc15MinEventTicker() logic exactly.
    Finds the next 15-minute boundary in ET and formats as KXBTC15M-YYMMMDDHHMM.
    Kept here only for the `ticker` field in the POST payload — BRTI itself
    is a single static page with no per-window URL.

    Examples:
        20:07 ET  →  next boundary = 20:15  →  KXBTC15M-25MAY312015
        20:14 ET  →  next boundary = 20:15  →  KXBTC15M-25MAY312015
        20:58 ET  →  next boundary = 21:00  →  KXBTC15M-25MAY312100
        23:55 ET  →  next boundary = 00:00 next day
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


def scrape_brti_price() -> float | None:
    """Scrape the current BRTI price from CF Benchmarks."""
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                )
            )
            page = context.new_page()

            page.route(
                "**/*.{png,jpg,jpeg,gif,svg,woff,woff2}",
                lambda route: route.abort()
            )
            page.route(
                "**/{analytics,tracking,segment,hotjar,intercom}**",
                lambda route: route.abort()
            )

            page.goto(BRTI_URL, wait_until="domcontentloaded", timeout=40000)
            page.wait_for_timeout(5000)

            # Prefer the CSS class selector — more stable than XPath if the DOM shifts
            price_el = page.locator("span.text-sm.font-semibold.tabular-nums").first
            price_text = price_el.text_content()
            price = float(price_text.replace("$", "").replace(",", "").strip())

            browser.close()
            print(f"[{now()}] 💰 BRTI: ${price:,.2f}")
            return price

    except Exception as e:
        print(f"[{now()}] ⚠ Scrape error: {e}")
        return None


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


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


# ── Polling ──────────────────────────────────────────────────────────────────

_poll_thread = None

def start_polling():
    """Single scrape + POST — called by scheduler on each trigger."""
    if datetime.now().minute not in ACTIVE_MINUTES:
        print(f"[{now()}] ■ Outside active window, skipping")
        return

    price = scrape_brti_price()
    if price is not None:
        post_to_spring(price)
    else:
        print(f"[{now()}] ⚠ No price retrieved, skipping POST")


def maybe_start_window():
    """Spawn a thread to scrape+POST if we're in an active window."""
    global _poll_thread
    minute = datetime.now().minute
    second = datetime.now().second

    if minute in ACTIVE_MINUTES:
        # Guard: don't fire before :30 in the first minute
        if minute in FIRST_MINUTES and second < 30:
            return
        print(f"[{now()}] ▶ Triggering scrape")
        _poll_thread = threading.Thread(target=start_polling, daemon=True)
        _poll_thread.start()
    else:
        print(f"[{now()}] Minute {minute} — not an active window, sleeping")


# ── Main ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 50)
    print("  BRTI (CF Benchmarks) Scraper")
    print(f"  Active at minutes: {sorted(ACTIVE_MINUTES)}")
    print(f"  Poll interval    : {POLL_INTERVAL}s")
    print(f"  Spring endpoint  : {SPRING_ENDPOINT}")
    print("=" * 50)

    # First-minute windows: anchor at :30, repeat every 7s via the global job
    schedule.every().minute.at(":30").do(
        lambda: maybe_start_window() if datetime.now().minute in FIRST_MINUTES else None
    )

    # Second-minute windows: anchor at :00
    schedule.every().minute.at(":00").do(
        lambda: maybe_start_window() if datetime.now().minute in SECOND_MINUTES else None
    )

    # Every 7s job covers :37, :44, :51, :58 (first min) and :07, :14 ... (second min)
    # The second < 30 guard in maybe_start_window() prevents early fires in FIRST_MINUTES
    schedule.every(POLL_INTERVAL).seconds.do(maybe_start_window)

    # Check immediately on startup in case we're already mid-window
    maybe_start_window()

    print(f"[{now()}] Scheduler running — press Ctrl+C to stop\n")
    while True:
        schedule.run_pending()
        time.sleep(0.5)