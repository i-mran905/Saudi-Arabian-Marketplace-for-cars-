# Changelog

## [1.1.0] — 2026-07-19

Same cleanup pass I did on the Warsaw jobs pipeline, applied here. No
change to what the pipeline actually outputs.

- Pulled `split_make_model` and `KNOWN_MAKES` out of `transform.py` into
  `normalize.py` so they're testable without a JVM — added
  `tests/test_normalize.py` (7 cases: two-word makes, unknown makes,
  empty/`None` inputs).
- Added `tests/test_ingest.py` for `parse_page_text`, the regex that turns
  a crawled page into listing rows — 6 cases against a realistic sample of
  crawler output, including the "Older than 2015" year format and listings
  with no neighborhood in the location string.
- Swapped `print()` for `logging` in all three scripts.
- `ingest.py` now catches a failed Apify run and reports why instead of
  dumping a traceback. `transform.py` handles a missing/corrupt input file
  and always closes the Spark session even if the job fails partway.
  `load.py` rolls back the SQLite write on failure instead of leaving a
  half-applied upsert.
- CI (`.github/workflows/ci.yml`): ruff + pytest on every push. Doesn't
  install PySpark for the test job since the tests don't need it — just
  `apify-client`, for importing `ingest.py`.
- LICENSE (MIT).

## [1.0.0] — 2026-07-12

First version. OpenSooq crawl → PySpark transform (make/model re-split,
dedup) → SQLite warehouse, producing a "most listed" ranking of cars in
Saudi Arabia. Not sales data — see the README for why, and why that
distinction matters here.

## Not done yet

- No test for `transform.py`'s actual Spark logic (dedup, the UDF wiring)
  — would need a local Spark session in CI, which I haven't set up.
- No test for the live crawl in `ingest.py`, obviously — would need a
  mocked Apify client.
- The model-level ranking still has messy multi-word model names (see the
  README's "Known limitation" section) — `split_make_model` fixes the
  make, not the model/trim boundary within it.
