# Contributing

Companion project to my Warsaw Data Engineer pipeline, same deal — solo
portfolio project, not actively maintained as an open-source library, but
open an issue or PR if you find something worth fixing.

## Getting it running

```bash
git clone https://github.com/i-mran905/Saudi-Arabian-Marketplace-for-cars-.git
cd Saudi-Arabian-Marketplace-for-cars-
pip install -r requirements.txt -r requirements-dev.txt
```

You'll need an Apify token to run `ingest.py`, and a Java runtime on your
`PATH` for `transform.py` (PySpark).

## Before you send a PR

```bash
ruff check .
ruff format --check .
pytest
```

Same checks run in CI. Tests cover `normalize.py`'s make/model splitting
and `ingest.py`'s regex parsing — both pure functions, no live crawl or
Spark session needed. `transform.py`'s Spark pipeline itself and the actual
OpenSooq crawl in `ingest.py` are only checked by running them for real.

## A note if you're extending the make list

`normalize.py`'s `KNOWN_MAKES` is specific to what actually shows up in the
Saudi market. If you add a make, add it to the multi-word section at the
top if it's more than one word (see the Land Rover / Mercedes Benz
comment) — otherwise the matcher will split it wrong.
