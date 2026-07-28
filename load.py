"""
load.py — Loads the cleaned listing + ranking parquet output into a
small SQLite warehouse.

Reads:  data/processed/listings.parquet
        data/processed/make_ranking.parquet
        data/processed/model_ranking.parquet
Writes: data/warehouse/saudi_cars.db  (tables: listings, make_ranking, model_ranking)

Why SQLite: same reasoning as the Warsaw jobs pipeline — zero setup, one
portable file, opens directly in Power BI / DB Browser for SQLite / any
SQL client. `listings` is keyed on a synthetic hash of its own content so
identical rows do not duplicate across loads. A listing whose hashed content
changes is stored as a new row because the crawl does not expose a stable
listing identifier.

Run:
  python load.py
"""

import hashlib
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
PROCESSED_DIR = BASE_DIR / "data" / "processed"
WAREHOUSE_DIR = BASE_DIR / "data" / "warehouse"
DB_PATH = WAREHOUSE_DIR / "saudi_cars.db"

LISTINGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS listings (
    listing_id      TEXT PRIMARY KEY,
    make            TEXT,
    model           TEXT,
    trim            TEXT,
    year            TEXT,
    condition       TEXT,
    price_sar       INTEGER,
    mileage_km      INTEGER,
    fuel            TEXT,
    spec            TEXT,
    city            TEXT,
    neighborhood    TEXT,
    listing_title   TEXT,
    source_page     TEXT,
    loaded_at_utc   TEXT NOT NULL
);
"""

RANKING_SCHEMA = """
CREATE TABLE IF NOT EXISTS make_ranking (
    make            TEXT PRIMARY KEY,
    listing_count   INTEGER,
    loaded_at_utc   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS model_ranking (
    make            TEXT,
    model           TEXT,
    listing_count   INTEGER,
    loaded_at_utc   TEXT NOT NULL,
    PRIMARY KEY (make, model)
);
"""

METHODOLOGY_VIEW = """
CREATE VIEW IF NOT EXISTS v_methodology_note AS
SELECT
  'ad-listing-volume-proxy' AS metric_type,
  'Counts reflect live OpenSooq marketplace ad-listing volume at crawl time, '
  || 'NOT official government or manufacturer sales figures. Used as a '
  || '"most listed" demand/supply proxy only.' AS note;
"""

LISTINGS_UPSERT = """
INSERT INTO listings (
    listing_id, make, model, trim, year, condition, price_sar, mileage_km,
    fuel, spec, city, neighborhood, listing_title, source_page, loaded_at_utc
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(listing_id) DO UPDATE SET
    make=excluded.make, model=excluded.model, trim=excluded.trim,
    year=excluded.year, condition=excluded.condition,
    price_sar=excluded.price_sar, mileage_km=excluded.mileage_km,
    fuel=excluded.fuel, spec=excluded.spec, city=excluded.city,
    neighborhood=excluded.neighborhood, listing_title=excluded.listing_title,
    source_page=excluded.source_page, loaded_at_utc=excluded.loaded_at_utc;
"""


def _listing_id(row) -> str:
    key = f"{row.make}|{row.model}|{row.trim}|{row.year}|{row.price_sar}|{row.mileage_km}|{row.listing_title}"
    return hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]


def write_warehouse(
    listings_df: pd.DataFrame,
    make_df: pd.DataFrame,
    model_df: pd.DataFrame,
    db_path: Path,
    loaded_at: Optional[str] = None,
) -> int:
    """Load one crawl snapshot and return the number of stored listings."""
    loaded_at = loaded_at or datetime.now(timezone.utc).isoformat()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(LISTINGS_SCHEMA)
        conn.executescript(RANKING_SCHEMA)
        conn.executescript(METHODOLOGY_VIEW)

        listing_rows = [
            (
                _listing_id(r),
                r.make,
                r.model,
                r.trim,
                r.year,
                r.condition,
                int(r.price_sar) if pd.notna(r.price_sar) else None,
                int(r.mileage_km) if pd.notna(r.mileage_km) else None,
                r.fuel,
                r.spec,
                r.city,
                r.neighborhood,
                r.listing_title,
                r.source_page,
                loaded_at,
            )
            for r in listings_df.itertuples(index=False)
        ]
        make_rows = [(r.make, int(r.listing_count), loaded_at) for r in make_df.itertuples(index=False)]

        model_rows = [
            (r.make, r.model, int(r.listing_count), loaded_at) for r in model_df.itertuples(index=False)
        ]

        try:
            conn.executemany(LISTINGS_UPSERT, listing_rows)
            # Rankings represent the current crawl, not all listings ever
            # observed. Replace them inside the same transaction so makes or
            # models absent from a later snapshot cannot remain as stale rows.
            conn.execute("DELETE FROM make_ranking")
            conn.execute("DELETE FROM model_ranking")
            conn.executemany(
                """
                INSERT INTO make_ranking (make, listing_count, loaded_at_utc)
                VALUES (?, ?, ?)
                """,
                make_rows,
            )
            conn.executemany(
                """
                INSERT INTO model_ranking (make, model, listing_count, loaded_at_utc)
                VALUES (?, ?, ?, ?)
                """,
                model_rows,
            )
            conn.commit()
        except sqlite3.Error:
            conn.rollback()
            raise

        total_listings = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
        logger.info(
            "Upserted %d listing rows. Warehouse table now has %d total rows.",
            len(listing_rows),
            total_listings,
        )

        logger.info("Top 10 most-listed makes (ad-volume proxy):")
        for row in conn.execute(
            "SELECT make, listing_count FROM make_ranking ORDER BY listing_count DESC LIMIT 10"
        ):
            logger.info("  %s", row)
        return total_listings
    finally:
        conn.close()


def main() -> None:
    for name in ("listings.parquet", "make_ranking.parquet", "model_ranking.parquet"):
        if not (PROCESSED_DIR / name).exists():
            raise SystemExit(f"{PROCESSED_DIR / name} not found. Run transform.py first.")

    listings_df = pd.read_parquet(PROCESSED_DIR / "listings.parquet")
    make_df = pd.read_parquet(PROCESSED_DIR / "make_ranking.parquet")
    model_df = pd.read_parquet(PROCESSED_DIR / "model_ranking.parquet")
    logger.info(
        "Read %d listings, %d makes, %d make+model combos",
        len(listings_df),
        len(make_df),
        len(model_df),
    )

    if listings_df.empty:
        logger.warning("No listings to load — nothing to do.")
        return

    write_warehouse(listings_df, make_df, model_df, DB_PATH)
    logger.info("Warehouse file: %s", DB_PATH)


if __name__ == "__main__":
    main()
