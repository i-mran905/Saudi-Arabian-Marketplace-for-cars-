# Future Improvements

Roadmap, ordered roughly by value-for-effort. None of this is implemented.

## Fix the model/trim boundary

The highest-value fix for data quality. Right now multi-word models get
truncated ("Land Cruiser" → "Land"). Extending the `KNOWN_MAKES` approach to
a per-make model list, or matching known model names within the remainder
string, would make the model-level ranking as trustworthy as the make-level
one. See `docs/limitations.md`.

## Arabic-script handling

`KNOWN_MAKES` is Latin-alphabet only. OpenSooq listings can carry
Arabic-script make/model text; normalizing Arabic and transliterated names to
the canonical make would capture listings currently missed or misfiled. For a
Saudi-market project specifically, this is the most domain-credible
improvement.

## Testing

- **Mock the Apify client** so the crawl-and-collect loop in `ingest.py` can
  be tested without a live token. (The regex parser is already tested.)
- **Run `transform.py` against a small local Spark session in CI** so the
  dedupe and UDF wiring are covered, not just the pure functions.

## Robustness

- **Schema validation on crawled output** so a change in OpenSooq's page
  structure fails loudly at ingest instead of silently parsing zero rows.
- **Retry/backoff** around the Apify call for transient failures.

## Data model

- **Price/mileage analytics.** The `listings` table already stores
  `price_sar` and `mileage_km`, so median price by make/model or
  price-vs-mileage views are a small addition on top of what's loaded.

## Productionization

- **Orchestrate** the three stages on a schedule (Airflow/Dagster).
- **Move raw snapshots to object storage** and the warehouse to Postgres or a
  lakehouse table if this needed to run continuously. See
  `docs/deployment.md`.
