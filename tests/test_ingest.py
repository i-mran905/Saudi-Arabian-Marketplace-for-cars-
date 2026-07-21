"""
Tests for ingest.py's parse_page_text — the regex that turns a crawled
page's plain text into structured listing dicts. Doesn't touch the network
or Apify at all, so this runs fine in CI.
"""

from ingest import parse_page_text

# One page's worth of crawled text, shaped like what the crawler actually
# returns (see the comment above LISTING_RE in ingest.py).
SAMPLE_PAGE_TEXT = (
    "2 hours ago\n"
    "Compare\n"
    "85,000 SAR\n"
    "2020 Toyota RAV 4 XLE\n"
    "Used\n"
    "45,000 km\n"
    "Gasoline\n"
    "Saudi Specs\n"
    "Al Malaz, Riyadh\n"
    "2020 Toyota RAV4 XLE for sale\n"
    "05XXXXXXXX\n"
    "Chat\n"
    "3 hours ago\n"
    "Compare\n"
    "120,000 SAR\n"
    "Older than 2015 Land Rover Range Rover Sport\n"
    "Used\n"
    "90,000 km\n"
    "Diesel\n"
    "GCC Specs\n"
    "Jeddah\n"
    "Land Rover for sale\n"
    "05XXXXXXXX\n"
    "Chat\n"
)


def test_parses_every_listing_block():
    listings = parse_page_text(SAMPLE_PAGE_TEXT, "https://example.com/page1")
    assert len(listings) == 2


def test_price_and_mileage_are_parsed_as_ints():
    listings = parse_page_text(SAMPLE_PAGE_TEXT, "https://example.com/page1")
    assert listings[0]["price_sar"] == 85000
    assert listings[0]["mileage_km"] == 45000


def test_neighborhood_and_city_split_on_comma():
    listings = parse_page_text(SAMPLE_PAGE_TEXT, "https://example.com/page1")
    assert listings[0]["neighborhood"] == "Al Malaz"
    assert listings[0]["city"] == "Riyadh"


def test_location_without_comma_has_no_neighborhood():
    listings = parse_page_text(SAMPLE_PAGE_TEXT, "https://example.com/page1")
    assert listings[1]["neighborhood"] is None
    assert listings[1]["city"] == "Jeddah"


def test_handles_older_than_year_format():
    listings = parse_page_text(SAMPLE_PAGE_TEXT, "https://example.com/page1")
    assert listings[1]["year"] == "Older than 2015"


def test_no_listings_in_text_returns_empty_list():
    assert parse_page_text("nothing here matches the pattern", "https://example.com") == []
