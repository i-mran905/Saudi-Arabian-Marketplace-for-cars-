# Testing

## What's tested

Two pure functions carry the real logic, and both are unit-tested with no
JVM and no live crawl:

`tests/test_normalize.py` — `split_make_model` in `normalize.py`:

- two-word makes (Land Rover, Mercedes Benz) resolved correctly,
- single-word make with a model+trim remainder,
- an unknown make falling back to the ingest split,
- make-only and single-token-model cases,
- `None` inputs not crashing.

`tests/test_ingest.py` — `parse_page_text` in `ingest.py`:

- a realistic two-listing page parsed into two rows,
- price and mileage parsed as integers,
- neighborhood/city split on the comma,
- a location with no comma yielding a null neighborhood,
- the "Older than 2015" year format,
- text with no listings returning an empty list.

`tests/test_load.py` — the SQLite warehouse load:

- ranking tables are replaced by a newer crawl,
- makes and models absent from the newer snapshot do not remain as stale
  ranking rows.

Run them:

```bash
pip install -r requirements-dev.txt
pytest
```

## Why the scope is what it is

The parsing and classification functions are tested directly, and the
snapshot behavior of the SQLite ranking tables has a database-level test.
What's *not* unit-tested:

- **The live crawl** in `ingest.py` (the Apify call and dataset paging) —
  needs a mocked client, not done yet.
- **The Spark job** in `transform.py` (dedupe, UDF wiring, file output) —
  needs a JVM + Spark session. Its substance is the two functions above,
  which *are* tested.

Pulling `split_make_model` out of `transform.py` into `normalize.py` is what
made the classification logic testable without Spark in the first place.

## Linting and formatting

```bash
ruff check .
ruff format --check .
```

Config in `pyproject.toml`.

## CI

`.github/workflows/ci.yml` runs `ruff check`, `ruff format --check`, and
`pytest` on every push and PR to `main`. The test job installs only
`apify-client` (needed to import `ingest.py`), not PySpark — the tests don't
touch Spark, so there's no reason to pull in a JVM-heavy dependency to run
them. See `docs/deployment.md`.

## Known gaps

Tracked in `docs/limitations.md` and `docs/future-improvements.md`.
