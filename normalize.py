"""
normalize.py — make/model re-splitting logic, pulled out of transform.py
so it can be unit-tested without a JVM (same reasoning as the Warsaw jobs
pipeline's normalize.py — same author, same habit).

transform.py wraps split_make_model() in a Spark UDF; the logic itself
lives here.
"""

from typing import Optional

# Canonical Saudi-market makes, longest (multi-word) first so the matcher
# doesn't stop early on "Land" when the real make is "Land Rover".
KNOWN_MAKES = sorted(
    [
        "Land Rover",
        "Mercedes Benz",
        "Range Rover",
        "Toyota",
        "Hyundai",
        "Ford",
        "Kia",
        "Chevrolet",
        "Nissan",
        "Honda",
        "Mazda",
        "BMW",
        "Mitsubishi",
        "Isuzu",
        "GMC",
        "Cadillac",
        "Dodge",
        "Renault",
        "Peugeot",
        "MG",
        "Changan",
        "Haval",
        "GAC",
        "BAIC",
        "Geely",
        "Suzuki",
        "Lexus",
        "Porsche",
        "MINI",
        "Infiniti",
        "Jetour",
        "Xpeng",
        "BYD",
        "Foton",
        "Audi",
        "Chrysler",
        "Fiat",
        "Mercury",
        "Tank",
        "Volkswagen",
        "Skoda",
        "Jeep",
        "Subaru",
        "Volvo",
        "Jaguar",
    ],
    key=len,
    reverse=True,
)


def split_make_model(make_raw: Optional[str], model_trim_raw: Optional[str]) -> tuple[str, str, str]:
    """Re-derive (make, model, trim) from the ingest step's loose split.

    ingest.py's regex grabs `make` as a greedy 1-2 word chunk, so a listing
    for a "Toyota RAV4 XLE" comes out of ingest.py as make="Toyota RAV",
    model_trim_raw="4 XLE" — wrong for anything with a two-word make (Land
    Rover, Mercedes Benz) and wrong when the model itself starts with a word
    that looks like part of the make. This re-joins the two fields and
    matches against KNOWN_MAKES instead, checking longer (multi-word) makes
    first.

    Falls back to the original loose split if nothing in KNOWN_MAKES
    matches at all (unlisted/rare makes) — better than dropping the row.
    """
    make_raw = make_raw or ""
    model_trim_raw = model_trim_raw or ""
    combined = f"{make_raw} {model_trim_raw}".strip()

    for known in KNOWN_MAKES:
        if combined.lower().startswith(known.lower() + " ") or combined.lower() == known.lower():
            remainder = combined[len(known) :].strip()
            parts = remainder.split(" ", 1)
            model = parts[0] if parts else ""
            trim = parts[1] if len(parts) > 1 else ""
            return known, model, trim

    parts = model_trim_raw.split(" ", 1)
    model = parts[0] if parts else ""
    trim = parts[1] if len(parts) > 1 else ""
    return make_raw, model, trim
