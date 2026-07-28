import sqlite3

import pandas as pd

from load import write_warehouse


def _listing(make: str, model: str, title: str) -> dict:
    return {
        "make": make,
        "model": model,
        "trim": "",
        "year": "2022",
        "condition": "Used",
        "price_sar": 70_000,
        "mileage_km": 30_000,
        "fuel": "Gasoline",
        "spec": "Saudi Specs",
        "city": "Riyadh",
        "neighborhood": None,
        "listing_title": title,
        "source_page": "https://example.com/cars",
    }


def test_rankings_are_replaced_when_a_new_snapshot_is_loaded(tmp_path):
    db_path = tmp_path / "saudi_cars.db"
    first_listings = pd.DataFrame(
        [
            _listing("Toyota", "Camry", "Camry listing"),
            _listing("Ford", "Taurus", "Taurus listing"),
        ]
    )
    first_makes = pd.DataFrame(
        [
            {"make": "Toyota", "listing_count": 1},
            {"make": "Ford", "listing_count": 1},
        ]
    )
    first_models = pd.DataFrame(
        [
            {"make": "Toyota", "model": "Camry", "listing_count": 1},
            {"make": "Ford", "model": "Taurus", "listing_count": 1},
        ]
    )

    write_warehouse(
        first_listings,
        first_makes,
        first_models,
        db_path,
        "2026-07-01T00:00:00+00:00",
    )
    write_warehouse(
        first_listings.iloc[[0]],
        pd.DataFrame([{"make": "Toyota", "listing_count": 1}]),
        pd.DataFrame([{"make": "Toyota", "model": "Camry", "listing_count": 1}]),
        db_path,
        "2026-07-02T00:00:00+00:00",
    )

    with sqlite3.connect(db_path) as conn:
        makes = conn.execute("SELECT make, listing_count FROM make_ranking ORDER BY make").fetchall()
        models = conn.execute(
            "SELECT make, model, listing_count FROM model_ranking ORDER BY make, model"
        ).fetchall()

    assert makes == [("Toyota", 1)]
    assert models == [("Toyota", "Camry", 1)]
