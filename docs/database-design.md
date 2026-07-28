# Database Design

The warehouse is a single SQLite database, `data/warehouse/saudi_cars.db`,
created and populated by `load.py`. It holds three tables and one view.

## `listings` table

One row per cleaned listing.

| Column | Type | Notes |
|--------|------|-------|
| `listing_id` | TEXT | **Primary key.** SHA-1 (first 16 hex chars) of the listing's content. |
| `make` | TEXT | Canonical make, resolved by `split_make_model`. |
| `model` | TEXT | First token after the make (approximate for multi-word models). |
| `trim` | TEXT | Remainder after the model token. |
| `year` | TEXT | e.g. "2020" or "Older than 2015". |
| `condition` | TEXT | New / Used. |
| `price_sar` | INTEGER | |
| `mileage_km` | INTEGER | |
| `fuel` | TEXT | Gasoline / Diesel / Hybrid / Electric. |
| `spec` | TEXT | e.g. "Saudi Specs", "GCC Specs", "Dealership". |
| `city` | TEXT | |
| `neighborhood` | TEXT | Nullable — absent when the location has no comma. |
| `listing_title` | TEXT | |
| `source_page` | TEXT | The crawled page URL. |
| `loaded_at_utc` | TEXT | **NOT NULL.** When the row was last upserted. |

### Why a content-hash primary key

Classifieds listings have no stable public ID in the crawled text. Hashing
the content (make, model, trim, year, price, mileage, title) gives a
deterministic key for identical content: an unchanged listing crawled again
produces the same `listing_id` and does not duplicate. Price and mileage are
part of the hash, so a listing with either value changed is stored as a new
row. The crawl output does not expose a stable listing identifier that could
reliably connect those two versions.

## `make_ranking` table

| Column | Type | Notes |
|--------|------|-------|
| `make` | TEXT | **Primary key.** |
| `listing_count` | INTEGER | Number of listings for the make. |
| `loaded_at_utc` | TEXT | NOT NULL. |

## `model_ranking` table

| Column | Type | Notes |
|--------|------|-------|
| `make` | TEXT | Composite PK part. |
| `model` | TEXT | Composite PK part. Approximate for multi-word models. |
| `listing_count` | INTEGER | |
| `loaded_at_utc` | TEXT | NOT NULL. |

Composite primary key `(make, model)`. Both ranking tables are replaced
transactionally on every load because they describe the latest crawl. This
also removes makes or models that are absent from a newer snapshot.

## `v_methodology_note` view

The methodology caveat is shipped **inside the database**, so anyone who
opens the file in a SQL client sees it without reading the README:

```sql
SELECT metric_type, note FROM v_methodology_note;
-- 'ad-listing-volume-proxy',
-- 'Counts reflect live OpenSooq marketplace ad-listing volume at crawl time,
--  NOT official government or manufacturer sales figures...'
```

## Naming discipline

Every count column is `listing_count`, never `sales` or `volume_sold`. This
is intentional — the schema itself refuses to let the data be misread as
sales figures. See `docs/engineering-decisions.md`.
