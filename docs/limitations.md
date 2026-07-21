# Limitations

Explicit boundaries, so nobody mistakes this for something it isn't.

## The big one: this is not sales data

The single most important limitation. Counts reflect **live marketplace
ad-listing volume** on OpenSooq at crawl time — how many cars are advertised
— **not** how many were sold, and not official government or manufacturer
figures. It's a demand/supply proxy. This is stated in the README, in the
ingest wrapper's `note` field, in the `v_methodology_note` database view, and
in every `listing_count` column name. Real sales data is paywalled and has no
free scriptable source.

## Model-level ranking is best-effort text parsing

The ingest regex takes the first token after the make as the model, so
multi-word models are truncated:

- "Toyota Land Cruiser" → model "Land"
- "Hyundai Santa Fe" → model "Santa"

`split_make_model` fixes the **make** boundary (so counts roll up under the
right brand) but not the model/trim boundary within it. **Use the make-level
ranking as the reliable table; treat the model-level ranking as
approximate.**

## Data source

- **Single marketplace.** OpenSooq only. Cars listed only on other Saudi
  platforms aren't captured.
- **Point-in-time.** Each run is a snapshot of what was live at crawl time.
- **Sample size.** The committed sample is ~289 listings after dedup — enough
  to be illustrative, not a market census.

## Scale

- **Single machine.** PySpark runs `local[*]`; it's Spark-shaped but has only
  been run against hundreds of rows.
- **SQLite warehouse.** One file, one writer.

## Parsing fragility

- The listing regex is tuned to the crawler's current plain-text output. If
  OpenSooq changes its page structure, the regex would need updating. There's
  no schema validation to catch that automatically yet (see
  `docs/future-improvements.md`).
