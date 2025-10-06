# Databricks notebook source
# --- "Drop + SCD2 Sync" Notebook ---
# --- Widgets & Config ---
dbutils.widgets.text("share_names", "", "Enter Share Names (comma-separated)")
raw = dbutils.widgets.get("share_names")
if not raw.strip():
    raise ValueError("'share_names' must be provided.")
share_names = [s.strip() for s in raw.split(",") if s.strip()]
print(f"Input shares: {share_names}")

import time
from functools import reduce
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col, lit, current_timestamp, count, when, expr
)

PROPAGATION_WAIT_SECS = 8
FUTURE_TS = lit("9999-01-01").cast("timestamp")

def null_safe_diff(tcol, scol):
    return (
        (tcol.isNull() & scol.isNotNull()) |
        (tcol.isNotNull() & scol.isNull()) |
        (tcol != scol)
    )

def scd2_merge(
    source_df,
    target_table_fqn: str,
    business_keys: list,
    attribute_cols: list,
    label: str
):
    """
    Generic SCD2 implementation:
      - Close (end_date, is_current=false) rows where any attribute changed.
      - Insert brand new business keys.
      - Expire rows missing from source.
      - Append new current versions for changed keys.
    """
    tgt = DeltaTable.forName(spark, target_table_fqn)

    # Step 1: MERGE to handle updates, deletes, and new inserts
    join_cond = reduce(
        lambda a, b: a & b,
        [col(f"t.{k}") == col(f"s.{k}") for k in business_keys]
    ) & (col("t.is_current") == lit(True))

    attr_changed_cond = reduce(
        lambda a, b: a | b,
        [null_safe_diff(col(f"t.{c}"), col(f"s.{c}")) for c in attribute_cols]
    ) if attribute_cols else lit(False)

    insert_map = {c: col(f"s.{c}") for c in business_keys + attribute_cols}
    insert_map.update({
        "effective_date": current_timestamp(),
        "end_date": FUTURE_TS,
        "is_current": lit(True)
    })

    tgt.alias("t").merge(
        source_df.alias("s"),
        join_cond
    ).whenMatchedUpdate(
        condition=attr_changed_cond,
        set={"end_date": current_timestamp(), "is_current": lit(False)}
    ).whenNotMatchedInsert(
        values=insert_map
    ).whenNotMatchedBySourceUpdate(
        condition=col("t.is_current") == lit(True),
        set={"end_date": current_timestamp(), "is_current": lit(False)}
    ).execute()

    # Step 2: Insert new versions for changed keys
    current_active = spark.table(target_table_fqn).filter("is_current = true").alias("ca")
    src_alias = source_df.alias("s")

    attr_equal = reduce(
        lambda a, b: a & b,
        [
            ((col(f"ca.{c}") == col(f"s.{c}")) |
             (col(f"ca.{c}").isNull() & col(f"s.{c}").isNull()))
            for c in attribute_cols
        ]
    ) if attribute_cols else lit(True)

    key_join = reduce(
        lambda a, b: a & b,
        [col(f"ca.{k}") == col(f"s.{k}") for k in business_keys]
    )

    candidates = src_alias.join(
        current_active,
        key_join & attr_equal,
        how="left"
    ).where(col(f"ca.{business_keys[0]}").isNull())

    if candidates.head(1):
        to_insert = (
            candidates
            .select(*(business_keys + attribute_cols))
            .withColumn("effective_date", current_timestamp())
            .withColumn("end_date", FUTURE_TS)
            .withColumn("is_current", lit(True))
        )
        to_insert.write.format("delta").mode("append").saveAsTable(target_table_fqn)

    cur_cnt = spark.table(target_table_fqn).filter("is_current").count()
    print(f"[{label}] current rows = {cur_cnt}")

# --- Main Logic ---
# 1. Drop requested shares
for sh in share_names:
    spark.sql(f"DROP SHARE IF EXISTS `{sh}`")
    print(f"Dropped share (if existed): {sh}")

# 2. Wait for propagation
print(f"Waiting {PROPAGATION_WAIT_SECS}s for catalog propagation...")
time.sleep(PROPAGATION_WAIT_SECS)

# 3. Read system sources
sys_shares = spark.table("system.information_schema.shares")
sys_privs = spark.table("system.information_schema.share_recipient_privileges")
sys_usage = spark.table("system.information_schema.table_share_usage")

# 4. Shares source (enrich status)
shares_source_df = (
    sys_shares.alias("s")
    .join(sys_privs.alias("p"), on="share_name", how="left")
    .groupBy(
        "s.share_name", "s.share_owner", "s.comment",
        "s.created", "s.created_by", "s.last_altered", "s.last_altered_by"
    )
    .agg(count("p.recipient_name").alias("recipient_count"))
    .withColumn(
        "status",
        when(col("recipient_count") > 0, lit("shared")).otherwise(lit("created"))
    )
    .drop("recipient_count")
)

# Determine which requested shares are now absent
deleted_shares = [s for s in share_names if sys_shares.filter(col("share_name") == s).count() == 0]
print(f"Confirmed deleted shares: {deleted_shares}")

# Defensive pre-expire shares
if deleted_shares:
    shares_delta = DeltaTable.forName(spark, "databricks_pro.my_schema.shares")
    shares_delta.update(
        condition=(col("share_name").isin(deleted_shares)) & (col("is_current") == lit(True)),
        set={"end_date": current_timestamp(), "is_current": lit(False)}
    )
    print("Pre-expired shares in target for confirmed deletions.")

# 5. SCD2: shares
scd2_merge(
    source_df=shares_source_df,
    target_table_fqn="databricks_pro.my_schema.shares",
    business_keys=["share_name"],
    attribute_cols=[
        "share_owner", "comment", "status",
        "created", "created_by", "last_altered", "last_altered_by"
    ],
    label="shares"
)

# 6. Privileges pre-expire
if deleted_shares:
    priv_delta = DeltaTable.forName(spark, "databricks_pro.my_schema.share_recipient_privileges")
    priv_delta.update(
        condition=(col("share_name").isin(deleted_shares)) & (col("is_current") == lit(True)),
        set={"end_date": current_timestamp(), "is_current": lit(False)}
    )
    print("Pre-expired privilege rows for deleted shares.")

# 7. SCD2: share_recipient_privileges
priv_source_df = sys_privs.select("grantor", "recipient_name", "share_name", "privilege_type")
scd2_merge(
    source_df=priv_source_df,
    target_table_fqn="databricks_pro.my_schema.share_recipient_privileges",
    business_keys=["share_name", "recipient_name", "privilege_type"],
    attribute_cols=["grantor"],
    label="share_recipient_privileges"
)

# 8. Usage pre-expire (This is the key fix)
if deleted_shares:
    print("Explicitly expiring usage rows for confirmed deleted shares.")
    usage_delta = DeltaTable.forName(spark, "databricks_pro.my_schema.table_share_usage")
    usage_delta.update(
        condition=(col("share_name").isin(deleted_shares)) & (col("is_current") == lit(True)),
        set={"end_date": current_timestamp(), "is_current": lit(False)}
    )
    print("Expired usage rows for deleted shares.")
else:
    print("No share deletions detected this run requiring explicit usage expiration.")

# 9. SCD2: table_share_usage
usage_source_df = sys_usage.select(
    "catalog_name", "schema_name", "table_name", "share_name",
    "partition_spec", "cdf_enabled", "start_version",
    "shared_as_schema", "shared_as_table", "comment"
)
scd2_merge(
    source_df=usage_source_df,
    target_table_fqn="databricks_pro.my_schema.table_share_usage",
    business_keys=["share_name", "table_name"],
    attribute_cols=[
        "catalog_name", "schema_name", "partition_spec", "cdf_enabled",
        "start_version", "shared_as_schema", "shared_as_table", "comment"
    ],
    label="table_share_usage"
)

print("Delete + cascade SCD2 synchronization complete.")