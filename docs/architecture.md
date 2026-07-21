# Architecture

## Overview

A batch pipeline in three file-connected stages, one script each. Each stage
reads what the previous one wrote, so any stage can be re-run on its own.

```mermaid
flowchart TD
    subgraph Ingest [ingest.py]
        A[Apify website-content-crawler<br/>OpenSooq Saudi Arabia] --> B[Parse page text with regex]
        B --> C[Raw JSON snapshot<br/>data/raw/*.json]
    end
    subgraph Transform [transform.py]
        C --> D[PySpark:<br/>dedupe, re-split make/model<br/>against KNOWN_MAKES]
        D --> E[listings + make_ranking + model_ranking<br/>parquet + csv]
    end
    subgraph Load [load.py]
        E --> F[SQLite warehouse<br/>data/warehouse/saudi_cars.db]
        F --> G[v_methodology_note view]
    end
    G --> H[Power BI / DB Browser / any SQL client]
```

## What this measures (and what it doesn't)

This project counts **ad-listing volume** on the OpenSooq classifieds
marketplace — how many cars of each make/model are currently advertised for
sale. It is **not** official sales data. Real Saudi new-car sales figures
exist but sit behind a paid membership, and no free source exposes them, so
this uses listing volume as an explicit demand/supply proxy. That
distinction is enforced everywhere: table and column names say
`listing_count`, never `sales`, and the warehouse ships a
`v_methodology_note` view so the caveat travels with the database file
itself. See `docs/limitations.md`.

## Why file-based stages

- **Raw is immutable.** `ingest.py` writes one timestamped file per run and
  never overwrites, so the original crawl is always available to re-process.
- **Each stage runs independently.** I re-ran `transform.py` against the same
  raw snapshot repeatedly while tuning the make/model splitting, without
  re-crawling.
- **Failures are isolated** to a single stage and can't corrupt the layer
  before it.

## Stage responsibilities

| Stage | Script | Reads | Writes | Engine |
|-------|--------|-------|--------|--------|
| Ingest | `ingest.py` | Apify crawler API | `data/raw/*.json` | Python + regex + apify-client |
| Transform | `transform.py` | latest raw JSON | `data/processed/{listings,make_ranking,model_ranking}.{parquet,csv}` | PySpark |
| Load | `load.py` | the three parquet files | `data/warehouse/saudi_cars.db` | pandas + sqlite3 |

## Where the logic lives

The two pieces of real logic are separated from the framework code so they
can be unit-tested without a JVM or a live crawl:

- **`normalize.py`** — `split_make_model` and the `KNOWN_MAKES` list, wrapped
  by `transform.py` in a PySpark UDF.
- **`parse_page_text`** in `ingest.py` — the regex that turns a crawled
  page's plain text into structured listing rows. It's a pure function, so
  it's tested directly against sample text.

See `docs/testing.md`.
