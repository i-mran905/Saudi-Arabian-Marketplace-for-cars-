# Saudi Arabia Car Market Pipeline (Most-Listed, Not Official Sales)

[![CI](https://github.com/i-mran905/Saudi-Arabian-Marketplace-for-cars-/actions/workflows/ci.yml/badge.svg)](https://github.com/i-mran905/Saudi-Arabian-Marketplace-for-cars-/actions/workflows/ci.yml)

An end-to-end batch data pipeline that answers "which cars show up most in
live for-sale listings in Saudi Arabia" by crawling a real classifieds
marketplace. Built as a companion to my Warsaw Data Engineer job-market
pipeline, themed around my background: I studied EV/hybrid vehicle
engineering before pivoting into data engineering, so this points the same
ingest → transform → load architecture at the automotive market.

## Overview

The pipeline crawls live listings, cleans and re-classifies them by make and
model with PySpark, and loads three tables into a SQL warehouse. It runs in
three decoupled stages, each a single script that reads what the previous one
wrote.

## Read this before the numbers: this is not sales data

**This measures ad-listing volume, not vehicle sales.** Saudi Arabia's real
new-car sales figures exist but sit behind a paid membership, and no free API
or actor exposes government/OEM sales registries. Rather than fabricate
numbers or silently substitute something else, this project counts how many
cars of each make/model are **currently advertised for sale** on OpenSooq
Saudi Arabia — a demand/supply proxy, explicitly not a sales claim. Every
table and column says `listing_count`, not `sales`, and the warehouse ships a
`v_methodology_note` view so the caveat travels with the database itself. See
[`docs/limitations.md`](docs/limitations.md).

## Business problem

Which car brands and models dominate the Saudi second-hand/classifieds
market right now? That's a real question for anyone in automotive retail,
insurance, or parts — and a natural fit for my mechanical/EV background. This
answers it with live marketplace data, while being scrupulous about what the
metric does and doesn't mean.

## Why this project exists

Coming from EV/hybrid engineering into data engineering, I wanted a second
end-to-end pipeline that (a) reused a solid architecture on a different data
shape — messy crawled text instead of a clean API — and (b) let me
demonstrate handling a genuinely awkward data-integrity question honestly,
rather than overstating what the numbers show.

## Architecture

```mermaid
flowchart LR
    A[OpenSooq Saudi Arabia<br/>Apify website-content-crawler] -->|ingest.py| B[(data/raw/<br/>timestamped JSON)]
    B -->|transform.py<br/>PySpark| C[(data/processed/<br/>listings + make_ranking + model_ranking)]
    C -->|load.py<br/>UPSERT| D[(data/warehouse/<br/>saudi_cars.db — SQLite)]
    D --> E[v_methodology_note view]
    E --> F[Power BI / any SQL client]
```

More detail in [`docs/architecture.md`](docs/architecture.md).

## Folder structure

```
.
├── ingest.py              # Apify crawl + regex parse -> data/raw/*.json
├── transform.py           # PySpark clean/dedupe/re-split -> data/processed/
├── load.py                # parquet -> SQLite warehouse (upsert)
├── normalize.py           # make/model re-splitting, split out so it's testable
├── tests/
│   ├── test_normalize.py
│   └── test_ingest.py     # tests the regex parser, not the live crawl
├── docs/                  # architecture, engineering decisions, db design, testing, etc.
├── sample_output/
├── requirements.txt
├── requirements-dev.txt   # pytest, ruff
└── pyproject.toml
```

## Pipeline flow

1. **`ingest.py`** — Crawls `sa.opensooq.com/en/cars/cars-for-sale` via
   Apify's `website-content-crawler` (headless Firefox, since the site is
   JS-rendered), parses each page's plain text into structured listing rows
   with a regex, and writes a timestamped raw JSON snapshot.
2. **`transform.py`** — Cleans with PySpark: drops exact duplicate listings,
   and re-splits the raw make/model text against a canonical list of ~40
   Saudi-market makes (checking two-word makes like "Land Rover" first) so
   counts roll up under the right brand. Outputs `listings`, `make_ranking`,
   and `model_ranking`.
3. **`load.py`** — Loads all three into a SQLite warehouse with an upsert
   keyed on a content hash, plus the `v_methodology_note` view.

## Technology stack

Python · PySpark · SQLite · Apify · pytest · ruff · GitHub Actions.
Local-only — no cloud infrastructure required.

## Engineering decisions

The choices worth explaining — the sales-vs-listings framing, re-splitting
make/model in transform rather than trusting ingest, the content-hash primary
key, and which ranking table to trust — are in
[`docs/engineering-decisions.md`](docs/engineering-decisions.md).

## Data quality strategy

- **Dedupe** exact repeat listings (they recur across adjacent crawl pages as
  the site's sort order shifts).
- **Make normalization** against a canonical `KNOWN_MAKES` list, multi-word
  makes checked first, so brands roll up correctly.
- **Honest metric naming** — `listing_count` everywhere, never `sales`.
- **Idempotent load** keyed on a content hash so re-crawls update in place.

## Error handling strategy

- `ingest.py` catches a failed Apify run and reports why.
- `transform.py` handles a missing/corrupt input file and always closes the
  Spark session via `try/finally`.
- `load.py` rolls back the SQLite transaction on failure instead of leaving a
  half-applied load.

## Testing

```bash
pip install -r requirements-dev.txt
ruff check .
ruff format --check .
pytest
```

`normalize.py`'s make/model splitting and `ingest.py`'s regex parser are both
unit-tested against sample data — no live crawl or Spark needed. Scope and
gaps in [`docs/testing.md`](docs/testing.md).

## CI/CD

GitHub Actions runs ruff + pytest on every push and PR to `main` (installing
only `apify-client`, not PySpark, since the tests don't touch Spark). No
continuous deployment — it's a local, on-demand pipeline. See
[`docs/deployment.md`](docs/deployment.md).

## Database design

Three tables (`listings` on a content-hash key, `make_ranking`,
`model_ranking`) plus the `v_methodology_note` view. Full schema in
[`docs/database-design.md`](docs/database-design.md).

## How to run

**Prerequisites:** Python 3.9+ and a Java runtime (8/11/17) on `PATH` for
PySpark.

```bash
pip install -r requirements.txt
export APIFY_API_TOKEN="your-token-from-console.apify.com"

python ingest.py --pages 10   # -> data/raw/raw_opensooq_cars_*.json
python transform.py            # -> data/processed/{listings,make_ranking,model_ranking}.parquet + .csv
python load.py                  # -> data/warehouse/saudi_cars.db
```

## Expected output

`transform.py` logs the most-listed makes and make+model combos; `load.py`
reports rows upserted and the top 10 makes. `sample_output/` has a real
committed run: `raw_snapshot_sample.json` (300 parsed listings),
`listings_sample.csv`, and the two ranking CSVs.

From the July 2026 snapshot (289 listings after dedup): **Toyota** was the
most-listed make (59, ~20%), then Hyundai (48) and Ford (30). At the model
level, **Toyota Camry** led (19), ahead of Hyundai Elantra (14) and Hyundai
Sonata (11) — again, listing volume, not sales.

## Screenshots

<!-- TODO: add a screenshot of the warehouse open in Power BI / DB Browser
     showing make_ranking, and of a CI run passing. -->

_Placeholder — screenshots of the ranking tables in a BI tool and a passing
CI run to be added._

## Future improvements

Fixing the multi-word model boundary, Arabic-script make handling, mocked
ingest tests, and an in-CI Spark test — see
[`docs/future-improvements.md`](docs/future-improvements.md).

## Lessons learned

- **Crawled text is a different discipline from a clean API.** The whole
  make/model re-splitting step exists because the crawler gives you a blob of
  text, not typed fields — most of the engineering here is in disciplining
  that mess.
- **Naming can enforce integrity.** Committing to `listing_count` everywhere
  and shipping a methodology view inside the database means the "not sales"
  caveat can't get lost downstream — the schema itself protects the honest
  reading.
- **Know which of your outputs to trust.** The make-level ranking is solid;
  the model-level one is approximate. Saying so plainly is more useful than
  pretending both are equally reliable.

## License

[MIT](LICENSE)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).
