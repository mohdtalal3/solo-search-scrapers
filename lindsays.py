import os
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from db import get_latest_timestamp, update_latest_timestamp, insert_articles, is_subscription_active

load_dotenv()

BASE_URL = "https://www.lindsays.co.uk"
SITEMAP_URL = f"{BASE_URL}/sitemap.xml"
NEWS_BASE = f"{BASE_URL}/news-and-insights/news/"
SOURCE_NAME = "LINDSAYS"
SCRAPER_ID = 100
MAX_THREADS = 5

# NOTE: lindsays.co.uk sits behind a Security Check WAF (JS challenge) that
# blocks curl_cffi both direct and via SCRAPER_PROXY, even after a session
# warm-up. This scraper uses the warm-up session pattern — enable it in
# main.py once WAF access is solved (e.g. via a captcha solver).
PROXY = os.getenv("SCRAPER_PROXY")
PROXIES = {"http": PROXY, "https": PROXY} if PROXY else None

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

COMPANY_CONFIGS = [
    {
        "label": "Inglis Legal Recruitment",
        "company_id": os.getenv("INGLIS_LEGAL_RECRUITMENT_COMPANY_ID"),
    },
]

# Session — a warm-up request to the homepage establishes WAF cookies
# reused by all later requests.
session = requests.Session(proxies=PROXIES)
_session_ready = False


def init_session():
    """Send one request to the homepage to create the session / WAF cookies."""
    global _session_ready
    if _session_ready:
        return
    try:
        resp = session.get(
            f"{BASE_URL}/",
            headers=HEADERS,
            impersonate="chrome131",
            timeout=60,
        )
        print(f"🍪 Session warm-up ({BASE_URL}): HTTP {resp.status_code}")
    except Exception as e:
        print(f"⚠️  Session warm-up failed: {e}")
    _session_ready = True


def fetch_url(url, max_retries=3):
    """Fetch a URL via the session (Chrome impersonation + proxy)."""
    init_session()
    for attempt in range(max_retries):
        try:
            time.sleep(2)
            resp = session.get(
                url,
                headers=HEADERS,
                impersonate="chrome131",
                timeout=60,
            )
            resp.raise_for_status()
            return resp.text
        except Exception as e:
            if attempt < max_retries - 1:
                print(f"⚠️  Retry {attempt + 1}/{max_retries} for {url}: {e}")
                time.sleep(2)
            else:
                print(f"❌ Failed to fetch {url}: {e}")
                return None


def parse_sitemap(xml_content):
    """Return list of (loc, lastmod) for news article URLs, sorted newest first."""
    try:
        root = ET.fromstring(xml_content)
    except ET.ParseError as e:
        print(f"❌ XML parse error: {e}")
        return []

    entries = []
    for url_el in root.findall("{*}url"):
        loc_el = url_el.find("{*}loc")
        if loc_el is None:
            continue
        url = loc_el.text.strip()
        # Only news article pages under /news-and-insights/news/
        if not url.startswith(NEWS_BASE) or url.rstrip("/") == NEWS_BASE.rstrip("/"):
            continue
        lastmod_el = url_el.find("{*}lastmod")
        lastmod = lastmod_el.text.strip() if lastmod_el is not None else ""
        entries.append((url, lastmod))

    # Sort newest first
    entries.sort(key=lambda x: x[1], reverse=True)
    return entries


def scrape_article(url, lastmod):
    html = fetch_url(url)
    if not html:
        return None

    soup = BeautifulSoup(html, "html.parser")

    # Title — h1 inside the article
    h1 = soup.select_one("article h1") or soup.find("h1")
    title = h1.get_text(strip=True) if h1 else ""
    if not title:
        print(f"⚠️  No title found, skipping: {url}")
        return None

    # Body — the richtext block inside the article
    content = soup.select_one('article div[data-cb-block="richtext"]')
    if not content:
        return None

    for tag in content.select("script, style, iframe, form"):
        tag.decompose()

    text = content.get_text(" ", strip=True)
    text = " ".join(text.split())
    if not text:
        return None

    return {
        "url": url,
        "date": lastmod,
        "title": title,
        "text": text,
        "lastmod": lastmod,
        "scraper_id": SCRAPER_ID,
    }


def main():
    # Exit before fetching anything if no company has an active subscription
    active_configs = [
        c for c in COMPANY_CONFIGS
        if is_subscription_active(SCRAPER_ID, c["company_id"])
    ]
    if not active_configs:
        print("⏭️  All subscriptions inactive — skipping scraper entirely")
        return

    print(f"🔍 Fetching sitemap: {SITEMAP_URL}")
    xml_content = fetch_url(SITEMAP_URL)
    if not xml_content or not xml_content.lstrip().startswith("<?xml"):
        print("❌ Could not fetch sitemap (WAF block?).")
        return

    entries = parse_sitemap(xml_content)
    if not entries:
        print("❌ No news entries found in sitemap.")
        return

    print(f"📋 Found {len(entries)} news entries in sitemap.")

    newest_timestamp = entries[0][1] if entries else None

    # Collect saved timestamps for every active company
    company_timestamps = {}
    for config in active_configs:
        company_id = config["company_id"]
        company_timestamps[company_id] = {
            "label": config["label"],
            "saved_timestamp": get_latest_timestamp(SCRAPER_ID, company_id),
        }

    # Determine which URLs need scraping across all active companies
    urls_to_scrape = set()
    for company_id, info in company_timestamps.items():
        ts = info["saved_timestamp"]
        if ts is not None:
            for loc, lastmod in entries:
                if lastmod > ts:
                    urls_to_scrape.add(loc)

    # Scrape each unique article once (threaded, max 5 workers)
    scraped_cache = {}
    if urls_to_scrape:
        lastmod_by_url = {loc: lastmod for loc, lastmod in entries}
        print(f"🔎 Scraping {len(urls_to_scrape)} unique article(s) with {MAX_THREADS} threads...")

        with ThreadPoolExecutor(max_workers=MAX_THREADS) as executor:
            future_to_url = {
                executor.submit(scrape_article, url, lastmod_by_url[url]): url
                for url in urls_to_scrape
            }
            for future in as_completed(future_to_url):
                url = future_to_url[future]
                try:
                    article = future.result()
                except Exception as e:
                    print(f"  ⚠️  Exception scraping {url}: {e}")
                    continue
                if article:
                    scraped_cache[url] = article
                    print(f"  ✅ {url}")
                else:
                    print(f"  ⛔ Failed to scrape: {url}")

    # Insert scraped articles for each active company
    for company_id, info in company_timestamps.items():
        label = info["label"]
        saved_timestamp = info["saved_timestamp"]

        print(f"\n{'='*60}")
        print(f"🏢 Processing: {label}")
        print(f"{'='*60}")

        # ----------------------------
        # FIRST RUN — NO SCRAPING
        # ----------------------------
        if saved_timestamp is None:
            print("🟢 First run detected — NOT scraping any articles.")
            if newest_timestamp:
                print("Saving latest timestamp:", newest_timestamp)
                update_latest_timestamp(SCRAPER_ID, company_id, newest_timestamp)
            continue

        # ----------------------------
        # SUBSEQUENT RUNS — save new
        # ----------------------------
        print("Previously saved timestamp:", saved_timestamp)

        new_entries = [
            (loc, lastmod)
            for loc, lastmod in entries
            if lastmod > saved_timestamp
        ]

        if not new_entries:
            print("⛔ No new articles found.")
            continue

        print(f"🆕 Found {len(new_entries)} new articles.")

        company_articles = [
            dict(cached, company_id=company_id)
            for loc, _ in new_entries
            if (cached := scraped_cache.get(loc))
        ]

        if company_articles:
            inserted_count = insert_articles(company_articles)
            print(f"✅ Inserted {inserted_count} articles for {label}")

        if newest_timestamp:
            update_latest_timestamp(SCRAPER_ID, company_id, newest_timestamp)
            print("🕒 New latest timestamp saved:", newest_timestamp)


if __name__ == "__main__":
    main()
