# Engineering Decisions

The non-obvious choices in this project and why I made them.

## Listing volume, framed honestly as a proxy — not sales

The headline decision. Real Saudi new-car sales data is paywalled and has no
free, scriptable source. Rather than fabricate sales numbers or quietly
present listing counts as if they were sales, the whole project is built
around **ad-listing volume as an explicit demand/supply proxy**. Every table
and column says `listing_count`, the ingest wrapper carries a `note` field
explaining the methodology, and the warehouse ships a `v_methodology_note`
view. The honest framing is a feature, not a disclaimer bolted on at the end.

## Make/model is re-split in transform, not trusted from ingest

The crawler returns plain text, and the ingest regex grabs `make` as a
greedy one-or-two-word chunk. That's wrong for two-word makes (it would read
"Toyota RAV" as the make of a Toyota RAV4) and for two-word brands like
"Land Rover" and "Mercedes Benz". So `transform.py` re-joins the make and
model text and re-splits it against a canonical `KNOWN_MAKES` list, checking
the multi-word makes first so it doesn't stop early on "Land" when the real
make is "Land Rover".

Trade-off: `KNOWN_MAKES` is a hand-maintained list. A make not on it falls
back to the ingest step's looser guess rather than being dropped — better a
slightly-off row than a lost one.

## Content-hash primary key for listings

Classifieds listings have no stable public ID in the crawled text, so
`load.py` derives `listing_id` as a SHA-1 hash of the listing's own content
(make, model, trim, year, price, mileage, title). This makes the load
repeatable for identical rows: unchanged content hashes to the same ID and
does not duplicate. If price or mileage changes, the row receives a new ID.
The crawler output does not provide a stable listing ID that could safely
connect versions.

## Two ranking tables, and which one to trust

Transform emits both `make_ranking` and `model_ranking`. The make-level
ranking is reliable. The model-level one is best-effort: because the regex
takes the first token after the make as the model, multi-word models come
out truncated ("Land Cruiser" → "Land"). This is documented rather than
hidden — `docs/limitations.md` says outright that make-level is the trustworthy
table.

## SQLite, logging, UPSERT

Same reasoning as the companion Warsaw pipeline: SQLite because it is a
zero-setup single-user analytics store; `logging` over `print` so output is
timestamped and filterable; an upsert prevents duplicate rows when the
content hash is unchanged.
