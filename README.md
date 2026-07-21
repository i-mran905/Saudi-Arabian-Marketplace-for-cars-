# Saudi Arabia Car Market Pipeline (Most-Listed, Not Official Sales)

[![CI](https://github.com/i-mran905/Saudi-Arabian-Marketplace-for-cars-/actions/workflows/ci.yml/badge.svg)](https://github.com/i-mran905/Saudi-Arabian-Marketplace-for-cars-/actions/workflows/ci.yml)

A small end to end data pipeline that answers "which cars show up most in
live for-sale listings in Saudi Arabia" by scraping a real classifieds
marketplace. Built as a companion piece to my Warsaw Data Engineer job market
pipeline, but themed around my actual background: I studied EV/hybrid vehicle
engineering before pivoting into data engineering, so this points the same
ingest -> transform -> load architecture at the automotive market instead.

## Read this before the numbers below

**This is not official sales data.** Saudi Arabia's real new-car sales
figures exist but are locked behind a paid membership on the site that
publishes them (bestsellingcarsblog.com's per-model breakdowns are
Platinum-only), and no free API or Apify actor exposes government/OEM sales
registries for the Saudi market. Rather than fabricate numbers or silently
substitute something else, this project scrapes live listings from
**OpenSooq Saudi Arabia** (a real classifieds marketplace) and counts
**ad-listing volume** by make and model — i.e. how many cars are currently
being advertised for sale, not how many were sold. OpenSooq's own site FAQ
describes its "popular models" the same way (ad-posting volume), so this
project's framing matches the source's own methodology. Every table and
column name in this repo says "listing_count", not "sales", to keep that
honest.

## Pipeline

```mermaid
flowchart LR
    A[OpenSooq Saudi Arabia\nApify website-content-crawler] -->|ingest.py| B[(data/raw/\ntimestamped JSON)]
    B -->|transform.py\nPySpark| C[(data/processed/\nlistings + make_ranking + model_ranking)]
    C -->|load.py\nUPSERT| D[(data/warehouse/\nsaudi_cars.db — SQLite)]
    D --> E[Power BI /\nany SQL client]
```

1. **`ingest.py`** — Crawls `sa.opensooq.com/en/cars/cars-for-sale` (10 pages,
   ~30 listings/page) via Apify's `apify/website-content-crawler` actor
   (headless Firefox, since the site is JS-rendered). Parses each page's
   extracted text with a regex into structured listing records (price, year,
   make, model/trim, condition, mileage, fuel, spec, city) and writes a
   timestamped raw JSON snapshot to `data/raw/`.

2. **`transform.py`** — Cleans the raw snapshot with PySpark: drops exact
   duplicate listings (a listing occasionally repeats across adjacent crawl
   pages as the site's sort order shifts), and re-splits the raw `make`/
   `model` text against a canonical list of ~40 known Saudi-market car makes
   (checking two-word makes like "Land Rover" and "Mercedes Benz" first) so
   counts roll up under the correct brand instead of the ingest step's looser
   guess. That re-splitting logic lives in `normalize.py` now (see below) so
   it's testable on its own. Outputs three tables: `listings` (per-row,
   cleaned), `make_ranking` (count by make), and `model_ranking` (count by
   make+model).

3. **`load.py`** — Loads all three into a SQLite warehouse
   (`data/warehouse/saudi_cars.db`) with upsert keyed on a content hash, so
   re-running the pipeline on a new crawl updates instead of duplicating.
   Includes a `v_methodology_note` view so the ad-volume-not-sales caveat
   travels with the database file itself, not just this README.

## Project structure

```
.
├── ingest.py              # Apify crawl -> data/raw/*.json
├── transform.py           # PySpark clean/dedupe -> data/processed/
├── load.py                # parquet -> SQLite warehouse (upsert)
├── normalize.py           # make/model re-splitting, split out so it's testable
├── tests/
│   ├── test_normalize.py
│   └── test_ingest.py     # tests the regex parser, not the live crawl
├── sample_output/
├── requirements.txt
└── requirements-dev.txt   # pytest, ruff — only needed if you're developing on this
```

## Sample output

`sample_output/` has a real run committed: `raw_snapshot_sample.json` (300
parsed listings from a live crawl), `listings_sample.csv`, and the two
ranking CSVs.

From the July 2026 snapshot (289 listings after dedup): **Toyota** was the
most-listed make (59 listings, ~20%), followed by Hyundai (48) and Ford (30).
At the model level, **Toyota Camry** was the single most-listed model (19),
ahead of Hyundai Elantra (14) and Hyundai Sonata (11) — consistent with
Camry's and Elantra's long-standing reputations as high-volume sellers in the
Saudi market, for whatever that consistency is worth given this is a
listings-volume proxy on a 289-row sample, not a market census.

**Known limitation:** the text-parsing regex sometimes leaves multi-word
model names split awkwardly (e.g. "Toyota Land Cruiser" shows up as model
"Land", "Hyundai Santa Fe" as model "Santa") since it takes the first token
after the make as the model. The make-level ranking is the more reliable of
the two tables for that reason; model-level is best-effort text parsing, not
a maintained taxonomy.

## Running it yourself

```bash
pip install -r requirements.txt
export APIFY_API_TOKEN="your-token-from-console.apify.com"

python ingest.py --pages 10   # -> data/raw/raw_opensooq_cars_*.json
python transform.py            # -> data/processed/{listings,make_ranking,model_ranking}.parquet + .csv
python load.py                  # -> data/warehouse/saudi_cars.db
```

## Testing

```bash
pip install -r requirements-dev.txt
ruff check .
ruff format --check .
pytest
```

Same three commands run in CI. Tests cover `normalize.py` (the make/model
re-splitting) and `ingest.py`'s regex parser — both run against sample
text/data, no live crawl or Spark session involved. `transform.py`'s actual
Spark job and the live OpenSooq crawl are still just manually verified.

## Stack

Python, PySpark, SQLite, Apify (`apify/website-content-crawler` actor).
Local-only — no cloud infra required to run it.
