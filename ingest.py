"""
ingest.py — Pulls live "Cars for Sale" listing pages from OpenSooq
Saudi Arabia (sa.opensooq.com) via the Apify `apify/website-content-crawler`
actor, parses each page's extracted text into structured per-listing records,
and writes a timestamped raw JSON snapshot.

IMPORTANT — what this data is, and isn't:
OpenSooq is a classifieds marketplace, not a sales register. This ingest
captures live AD-LISTING volume (how many ads mention a given make/model right
now), which this project uses throughout as a "most listed" demand proxy —
NOT official government or manufacturer sales figures. OpenSooq's own site FAQ
documents its "popular models" the same way (ad-posting volume). True
unit-level new-car sales data for Saudi Arabia exists but is paywalled
(e.g. bestsellingcarsblog.com's per-model tables are Platinum-membership
only), so there's no free, scriptable source for the real thing.

Writes: data/raw/raw_opensooq_cars_<timestamp>.json

Run:
  export APIFY_API_TOKEN="your-token-from-console.apify.com"
  python ingest.py --pages 10
"""

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from apify_client import ApifyClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
RAW_DIR = BASE_DIR / "data" / "raw"

ACTOR_ID = "apify/website-content-crawler"
START_URL = "https://sa.opensooq.com/en/cars/cars-for-sale"

METHOD_NOTE = (
    "This dataset reflects LIVE MARKETPLACE AD-LISTING VOLUME on OpenSooq Saudi "
    "Arabia at crawl time, not official government or manufacturer sales figures. "
    "'Most listed' is used throughout this project as a demand/supply proxy, "
    "explicitly NOT a claim of 'best-selling'. OpenSooq's own site FAQ documents "
    "its 'popular models' the same way (ad-posting volume)."
)

# One listing "block" in the crawler's plain-text output looks like:
#   <relative time>\nCompare\n<price> SAR\n<year> <make> <model...> <trim>\n
#   <New|Used>\n<mileage> km\n<fuel>\n<spec>\n<neighborhood>, <city>\n
#   <listing title>\n<masked phone>\nChat
# Fields vary slightly, so we parse with a permissive regex over each blob
# between "Compare" and "Chat".
LISTING_RE = re.compile(
    r"Compare\n"
    r"(?P<price>[\d,]+)\s*SAR\n"
    r"(?P<year>\d{4}|Older than \d{4})\s+"
    r"(?P<make>[A-Za-z0-9\-]+(?:\s[A-Za-z0-9\-]+)?)\s+"
    r"(?P<model_trim>.+?)\n"
    r"(?P<condition>New|Used)\n"
    r"(?P<mileage>[\d,]+)\s*km\n"
    r"(?P<fuel>Gasoline|Diesel|Hybrid|Electric)\n"
    r"(?P<spec>[A-Za-z]+ Specs|Dealership)\n"
    r"(?P<location>[^\n]+)\n"
    r"(?P<title>[^\n]+)\n"
    r"(?P<phone>[\dX]+)\nChat",
    re.MULTILINE,
)

# A handful of makes are two words (Land Rover, Mercedes Benz, etc.) — the
# generic regex above grabs one-or-two tokens for `make`, which is enough for
# a listing-count-by-make ranking; transform.py normalizes edge cases further.


def parse_page_text(text: str, page_url: str) -> list[dict]:
    """Parse one crawled page's plain text into a list of listing dicts."""
    listings = []
    for m in LISTING_RE.finditer(text):
        d = m.groupdict()
        location_parts = d["location"].split(",")
        city = location_parts[-1].strip() if location_parts else d["location"].strip()
        listings.append(
            {
                "price_sar": int(d["price"].replace(",", "")),
                "year": d["year"].strip(),
                "make": d["make"].strip(),
                "model_trim_raw": d["model_trim"].strip(),
                "condition": d["condition"],
                "mileage_km": int(d["mileage"].replace(",", "")),
                "fuel": d["fuel"],
                "spec": d["spec"],
                "neighborhood": location_parts[0].strip() if len(location_parts) > 1 else None,
                "city": city,
                "listing_title": d["title"].strip(),
                "source_page": page_url,
            }
        )
    return listings


def run_ingest(pages: int = 10) -> Path:
    token = os.environ.get("APIFY_API_TOKEN")
    if not token:
        sys.exit("Set APIFY_API_TOKEN before running ingest.py")

    client = ApifyClient(token)

    start_urls = [{"url": f"{START_URL}?page={p}"} for p in range(1, pages + 1)]

    run_input = {
        "startUrls": start_urls,
        "crawlerType": "playwright:firefox",
        "maxCrawlPages": pages,
        "proxyConfiguration": {"useApifyProxy": True},
    }

    logger.info("Starting Apify actor %s for %d OpenSooq listing pages...", ACTOR_ID, pages)
    try:
        run = client.actor(ACTOR_ID).call(run_input=run_input)
    except Exception as exc:
        sys.exit(f"Apify actor run failed: {exc}")

    dataset_id = run["defaultDatasetId"]
    run_id = run["id"]
    logger.info("Run %s complete. Dataset: %s", run_id, dataset_id)

    all_listings = []
    pages_crawled = 0
    offset = 0
    batch_size = 3
    while True:
        page = client.dataset(dataset_id).list_items(limit=batch_size, offset=offset, fields=["url", "text"])
        if not page.items:
            break
        for item in page.items:
            pages_crawled += 1
            all_listings.extend(parse_page_text(item.get("text", ""), item.get("url", "")))
        offset += batch_size
        if offset >= page.total:
            break

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out_path = RAW_DIR / f"raw_opensooq_cars_{ts}.json"

    wrapper = {
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": "sa.opensooq.com (OpenSooq Saudi Arabia) - Cars for Sale listings",
        "method": f"Apify {ACTOR_ID}, crawlerType=playwright:firefox",
        "run_id": run_id,
        "dataset_id": dataset_id,
        "pages_crawled": pages_crawled,
        "note": METHOD_NOTE,
        "item_count": len(all_listings),
        "items": all_listings,
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(wrapper, f, ensure_ascii=False, indent=2)

    logger.info("Parsed %d listings from %d pages -> %s", len(all_listings), pages_crawled, out_path)
    return out_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest OpenSooq Saudi Arabia car listings")
    parser.add_argument("--pages", type=int, default=10, help="Number of listing pages to crawl")
    args = parser.parse_args()
    run_ingest(pages=args.pages)
