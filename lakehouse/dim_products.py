"""Product dimension as a Type 2 slowly changing dimension (SCD2), from Coinbase's product catalogue.

Trading status and limits change over time (a product goes `cancel_only`, gets delisted, its minimum order
changes). SCD2 keeps every version with the interval it was true for, so a trade can be joined to the product
as it was *when the trade happened* (an as-of join; see sql/03_as_of_join.sql).

One MERGE does the whole update, using the standard "staged union" trick:
  - each snapshot row appears once keyed by product_id: it closes the current version if the attributes changed
  - changed rows appear again with a NULL key: never matching, so they insert the new current version
  - current versions whose product vanished from the snapshot are closed (WHEN NOT MATCHED BY SOURCE)
"""

import json
import urllib.request
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import cli
from lakehouse.log import log
from lakehouse.tables import Tables

PRODUCTS_URL = "https://api.exchange.coinbase.com/products"
# The attributes whose change creates a new version. Anything else (display text) is ignored on purpose.
TRACKED = (
    "base_currency",
    "quote_currency",
    "status",
    "trading_disabled",
    "cancel_only",
    "post_only",
    "limit_only",
    "min_market_funds",
)


def fetch_products() -> list[dict[str, Any]]:
    request = urllib.request.Request(PRODUCTS_URL, headers={"User-Agent": "coinbase-lakehouse"})
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (fixed https URL)
        body: Any = json.load(response)
    if not isinstance(body, list) or not body:
        raise RuntimeError(f"unexpected products response: {str(body)[:200]}")
    return body


def snapshot_frame(spark: SparkSession, products: list[dict[str, Any]]) -> DataFrame:
    rows = [
        (
            p["id"], p["base_currency"], p["quote_currency"], p["status"], bool(p["trading_disabled"]),
            bool(p["cancel_only"]), bool(p["post_only"]), bool(p["limit_only"]), str(p["min_market_funds"]),
        )
        for p in products
    ]  # fmt: skip
    schema = (
        "product_id string, base_currency string, quote_currency string, status string, trading_disabled boolean, "
        "cancel_only boolean, post_only boolean, limit_only boolean, min_market_funds string"
    )
    return spark.createDataFrame(rows, schema)


def apply_snapshot(spark: SparkSession, t: Tables, snapshot: DataFrame, snapshot_at: datetime) -> dict[str, int]:
    """Merge one full catalogue snapshot into the SCD2 dimension. Re-applying the same snapshot changes nothing."""
    # Hash of the tracked attributes: comparing one column instead of eight, and null-safe by construction.
    staged = snapshot.withColumn("row_hash", F.sha2(F.to_json(F.struct(*TRACKED)), 256)).withColumn(
        "snapshot_at", F.lit(snapshot_at).cast("timestamp")
    )
    current = spark.table(t.dim_products).where("is_current").select("product_id", F.col("row_hash").alias("cur_hash"))
    changed = staged.join(current, "product_id").where(F.col("row_hash") != F.col("cur_hash")).drop("cur_hash")
    # Count now: `changed` is lazy, and after the merge below nothing differs from the dimension any more.
    stats = {"snapshot_products": snapshot.count(), "changed": changed.count()}
    source = staged.withColumn("merge_key", F.col("product_id")).unionByName(
        changed.withColumn("merge_key", F.lit(None).cast("string"))
    )

    dim = F.col(t.dim_products + ".product_id")
    target_current = F.col(t.dim_products + ".is_current")
    target_hash = F.col(t.dim_products + ".row_hash")
    new_version = {c: source[c] for c in ("product_id", *TRACKED, "row_hash")} | {
        "valid_from": source["snapshot_at"],
        "valid_to": F.lit(None).cast("timestamp"),
        "is_current": F.lit(True),
    }
    (
        source.mergeInto(t.dim_products, (dim == source["merge_key"]) & target_current)
        .whenMatched(target_hash != source["row_hash"])
        .update({"is_current": F.lit(False), "valid_to": source["snapshot_at"]})
        .whenNotMatched()
        .insert(new_version)
        .whenNotMatchedBySource(target_current)
        .update({"is_current": F.lit(False), "valid_to": F.lit(snapshot_at).cast("timestamp")})
        .merge()
    )
    log("dim_products_merged", stats)
    return stats


def main() -> None:
    args = cli.parse()
    spark, tables = cli.session("dim_products", args.catalog)
    products = fetch_products()
    apply_snapshot(spark, tables, snapshot_frame(spark, products), datetime.now(UTC).replace(tzinfo=None))


if __name__ == "__main__":
    main()
