"""
Kalshi BTC15m Price Scraper + Scheduler
========================================
- Scrapes BRTI price from Kalshi every 10 seconds
- Active windows: the last minute before each 15-min mark
  i.e. when clock is at XX:14, XX:29, XX:44, XX:59
- POSTs the price to your Spring REST endpoint

Requirements:
    pip install playwright requests schedule
    playwright install chromium

Usage:
    python kalshi_scheduler.py
"""

import time
import threading
import requests
import schedule
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from playwright.sync_api import sync_playwright

# ── CONFIG ──────────────────────────────────────────────────────────────────
SPRING_ENDPOINT = "http://localhost:8080/api/btc-price"   # change to your endpoint
POLL_INTERVAL   = 7          # seconds between scrapes during active window
ACTIVE_MINUTES  = {14, 29, 44, 59}   # which minute of the hour to activate
# ACTIVE_MINUTES = {1, 2, 16, 17, 31, 32, 46, 47}
KALSHI_BASE_URL = "https://kalshi.com/markets/kxbtc15m/bitcoin-price-up-down"
ET              = ZoneInfo("America/New_York")
# ─────────────────────────────────────────────────────────────────────────────


def get_latest_ticker() -> str:
    """
    Replicates the Java latestBtc15MinEventTicker() logic exactly.
    Finds the next 15-minute boundary in ET and formats as KXBTC15M-YYМMMDDНHMM.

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

    # Format: yyMMMddHHmm uppercase  e.g. 25MAY312015
    formatted = target.strftime("%y%b%d%H%M").upper()
    return f"KXBTC15M-{formatted}"


def get_kalshi_url() -> str:
    ticker = get_latest_ticker()
    url = f"{KALSHI_BASE_URL}/{ticker.lower()}"
    print(f"[{now()}] 🔗 Ticker: {ticker}")
    print(f"[{now()}] 🌐 URL: {url}")
    return url


def scrape_brti_price() -> float | None:
    """Scrape the current BTC/BRTI price from the Kalshi market page."""
    kalshi_url = get_kalshi_url()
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

            # Block images/fonts to speed up load
            page.route(
                "**/*.{png,jpg,jpeg,gif,svg,woff,woff2}",
                lambda route: route.abort()
            )
            page.route(
                "**/{analytics,tracking,segment,hotjar,intercom}**",
                lambda route: route.abort()
            )

            page.goto(kalshi_url, wait_until="domcontentloaded", timeout=40000)
            page.wait_for_timeout(5000)

            brti_text = page.locator("h2.typ-headline-x10 span").first.text_content()
            price = float(brti_text.replace("$", "").replace(",", "").strip())

            browser.close()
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
        "source": "kalshi-brti",
    }
    try:
        resp = requests.post(SPRING_ENDPOINT, json=payload, timeout=5)
        print(f"[{now()}] ✓ Posted ${price:,.2f} → {resp.status_code}")
    except Exception as e:
        print(f"[{now()}] ✗ POST failed: {e}")


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


# ── Active window polling loop ───────────────────────────────────────────────

_polling = False
_poll_thread = None

def start_polling():
    """Scrape + POST every POLL_INTERVAL seconds until minute changes."""
    global _polling
    _polling = True
    print(f"[{now()}] ▶ Active window started — polling every {POLL_INTERVAL}s")

    while _polling:
        # Stop if we've left the active minute
        if datetime.now().minute not in ACTIVE_MINUTES:
            print(f"[{now()}] ■ Active window ended")
            _polling = False
            break

        price = scrape_brti_price()
        if price is not None:
            post_to_spring(price)
        else:
            print(f"[{now()}] ⚠ No price retrieved, skipping POST")

        # Sleep in small increments so we can exit cleanly
        for _ in range(POLL_INTERVAL * 10):
            if not _polling:
                break
            time.sleep(0.1)

# WINDOW_START_MINUTES = {1, 16, 31, 46}

def maybe_start_window():
    """Called every minute by scheduler — starts polling if in active window."""
    global _polling, _poll_thread
    minute = datetime.now().minute

    if minute in ACTIVE_MINUTES:
        if not _polling:
            _poll_thread = threading.Thread(target=start_polling, daemon=True)
            _poll_thread.start()
        else:
            print(f"[{now()}] Already polling, skipping")
    else:
        print(f"[{now()}] Minute {minute} — not an active window, sleeping")


# ── Main ────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 50)
    print("  Kalshi BTC15m Scraper")
    print(f"  Active at minutes: {sorted(ACTIVE_MINUTES)}")
    print(f"  Poll interval    : {POLL_INTERVAL}s")
    print(f"  Spring endpoint  : {SPRING_ENDPOINT}")
    print("=" * 50)

    # Check every minute whether we're in an active window
    schedule.every().minute.at(":00").do(maybe_start_window)

    # Also check immediately on startup in case we're already in a window
    maybe_start_window()

    print(f"[{now()}] Scheduler running — press Ctrl+C to stop\n")
    while True:
        schedule.run_pending()
        time.sleep(1)