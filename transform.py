"""
transform.py — Cleans the raw OpenSooq listing snapshot with
PySpark and produces a "most listed" ranking by make and by make+model.

Reads:  data/raw/raw_opensooq_cars_*.json   (latest file, written by ingest.py)
Writes: data/processed/listings.parquet + listings.csv   (cleaned per-listing rows)
        data/processed/make_ranking.parquet + make_ranking.csv (aggregated counts)

What "cleaning" means here:
  - The ingest regex captures `make` as a greedy 1-2 word chunk (e.g. it reads
    "Toyota RAV" as the make and "4 XLE" as the model/trim for a Toyota RAV4).
    This step re-splits `make` + `model_trim_raw` against a canonical list of
    known Saudi-market car makes (checking two-word makes like "Land Rover"
    and "Mercedes Benz" first) so counts roll up under the correct brand. The
    matching logic itself lives in normalize.py (unit-tested there, since it
    doesn't need Spark to run).
  - Drops exact duplicate listings (same price/year/make/model/mileage/title —
    a listing occasionally repeats across adjacent crawl pages as the site's
    own sort order shifts between requests).
  - Buckets `year` into `new_or_used` decade-free bands, keeps mileage/price
    as numeric.

Run:
  python transform.py
"""

import glob
import json
import logging
import os
import shutil
from pathlib import Path
from typing import Optional

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from normalize import split_make_model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"


def find_latest_raw_file() -> Path:
    candidates = sorted(glob.glob(str(RAW_DIR / "raw_opensooq_cars_*.json")))
    if not candidates:
        raise SystemExit(f"No raw files found in {RAW_DIR}. Run ingest.py first.")
    return Path(candidates[-1])


def main(input_path: Optional[Path] = None) -> None:
    input_path = input_path or find_latest_raw_file()
    logger.info("Reading %s", input_path)

    try:
        with open(input_path, encoding="utf-8") as f:
            wrapper = json.load(f)
    except FileNotFoundError:
        raise SystemExit(f"Input file not found: {input_path}") from None
    except json.JSONDecodeError as exc:
        raise SystemExit(f"{input_path} is not valid JSON ({exc}). Was the crawl interrupted?") from exc

    items = wrapper["items"]
    logger.info("%d raw listing rows. note: %s...", len(items), wrapper.get("note", "")[:80])
    if not items:
        logger.warning("Snapshot has zero listings — nothing to transform.")

    spark = SparkSession.builder.appName("saudi-cars-transform").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        _transform(spark, items)
    finally:
        spark.stop()


def _transform(spark, items: list) -> None:
    df = spark.createDataFrame(items)

    # dedupe exact repeat listings (can appear on adjacent pages as sort order shifts)
    dedup_cols = ["price_sar", "year", "make", "model_trim_raw", "mileage_km", "listing_title"]
    before = df.count()
    df = df.dropDuplicates(dedup_cols)
    after = df.count()
    logger.info("Deduped %d -> %d rows", before, after)

    split_udf = F.udf(lambda make, model_trim: json.dumps(split_make_model(make, model_trim)), StringType())
    df = df.withColumn("_split", split_udf(F.col("make"), F.col("model_trim_raw")))
    df = (
        df.withColumn("make_clean", F.get_json_object(F.col("_split"), "$[0]"))
        .withColumn("model_clean", F.get_json_object(F.col("_split"), "$[1]"))
        .withColumn("trim_clean", F.get_json_object(F.col("_split"), "$[2]"))
        .drop("_split")
    )

    listings = (
        df.select(
            "make_clean",
            "model_clean",
            "trim_clean",
            "year",
            "condition",
            "price_sar",
            "mileage_km",
            "fuel",
            "spec",
            "city",
            "neighborhood",
            "listing_title",
            "source_page",
        )
        .withColumnRenamed("make_clean", "make")
        .withColumnRenamed("model_clean", "model")
        .withColumnRenamed("trim_clean", "trim")
    )

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    listings_parquet = PROCESSED_DIR / "listings.parquet"
    if listings_parquet.exists():
        shutil.rmtree(listings_parquet)
    listings.write.parquet(str(listings_parquet))

    _write_single_csv(listings, PROCESSED_DIR / "listings.csv")

    make_ranking = (
        listings.groupBy("make").agg(F.count("*").alias("listing_count")).orderBy(F.desc("listing_count"))
    )
    logger.info("Most-listed makes (ad-volume proxy, NOT sales figures):")
    make_ranking.show(20, truncate=False)

    make_ranking_parquet = PROCESSED_DIR / "make_ranking.parquet"
    if make_ranking_parquet.exists():
        shutil.rmtree(make_ranking_parquet)
    make_ranking.write.parquet(str(make_ranking_parquet))
    _write_single_csv(make_ranking, PROCESSED_DIR / "make_ranking.csv")

    model_ranking = (
        listings.groupBy("make", "model")
        .agg(F.count("*").alias("listing_count"))
        .orderBy(F.desc("listing_count"))
    )
    logger.info("Most-listed make+model combos:")
    model_ranking.show(20, truncate=False)

    model_ranking_parquet = PROCESSED_DIR / "model_ranking.parquet"
    if model_ranking_parquet.exists():
        shutil.rmtree(model_ranking_parquet)
    model_ranking.write.parquet(str(model_ranking_parquet))
    _write_single_csv(model_ranking, PROCESSED_DIR / "model_ranking.csv")

    logger.info("Wrote outputs to %s", PROCESSED_DIR)


def _write_single_csv(spark_df, out_path: Path):
    tmp_dir = out_path.with_suffix(".csv_tmp")
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    spark_df.coalesce(1).write.option("header", True).csv(str(tmp_dir))
    part_file = next(tmp_dir.glob("part-*.csv"))
    shutil.move(str(part_file), str(out_path))
    shutil.rmtree(tmp_dir)


if __name__ == "__main__":
    main()
