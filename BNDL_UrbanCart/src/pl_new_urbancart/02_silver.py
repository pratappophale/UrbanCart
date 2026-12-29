# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver: cleanse, deduplicate, MERGE, SCD2

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "urbancart_dev")
cat = dbutils.widgets.get("catalog")
CHK = f"/Volumes/{cat}/landing/checkpoints/silver"

# COMMAND ----------

def latest(df, keys, order="_ingested_at"):
    w = Window.partitionBy(*keys).orderBy(F.col(order).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def merge(df, table, keys, update_if=None, update=True):
    """Upsert. update=False gives insert-only, which is safe to rerun."""
    s = df.sparkSession
    name = f"{cat}.{table}"
    if not s.catalog.tableExists(name):
        df.limit(0).write.saveAsTable(name)
    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    m = DeltaTable.forName(s, name).alias("t").merge(df.alias("s"), cond)
    if update:
        m = m.whenMatchedUpdateAll(condition=update_if)
    m.whenNotMatchedInsertAll().execute()

def run(source, handler):
    for attempt in range(3):
        try:
            (spark.readStream.table(f"{cat}.bronze.{source}")
                .writeStream.foreachBatch(handler)
                .option("checkpointLocation", f"{CHK}/{source}")
                .trigger(availableNow=True).start().awaitTermination())
            return print("done", source)
        except Exception as e:
            if attempt == 2:
                raise
            print(f"Retrying {source}: {str(e)[:200]}")

def clean(df):
    return df.drop("_rescued_data", "_source_file")

# COMMAND ----------

# SCD Type 2, written by hand
def scd2(key):
    def handler(df, batch_id):
        s = df.sparkSession
        name = f"{cat}.silver.{'customers' if key == 'customer_id' else 'products'}_scd2"
        df = clean(df).withColumn("updated_at", F.to_timestamp("updated_at"))
        if "operation" not in df.columns:
            df = df.withColumn("operation", F.lit("U"))
        if key == "product_id":
            df = (df.withColumn("unit_price", F.col("unit_price").cast("double"))
                    .withColumn("cost_price", F.col("cost_price").cast("double")))
        df = df.dropDuplicates([key, "updated_at"])
        w = Window.partitionBy(key).orderBy("updated_at")
        ranked = df.withColumn("_rn", F.row_number().over(w))

        def shape(x):
            return (x.withColumn("valid_from", F.col("updated_at"))
                     .withColumn("valid_to", F.lit(None).cast("timestamp"))
                     .withColumn("is_current", F.lit(True))
                     .drop("_rn", "operation", "updated_at", "_ingested_at"))

        if not s.catalog.tableExists(name):
            shape(ranked).limit(0).write.saveAsTable(name)

        # one change per key at a time, oldest first
        for i in range(1, (ranked.agg(F.max("_rn")).first()[0] or 0) + 1):
            chg = ranked.filter(F.col("_rn") == i)
            (DeltaTable.forName(s, name).alias("t")
                .merge(chg.alias("s"), f"t.{key} = s.{key} AND t.is_current AND s.updated_at > t.valid_from")
                .whenMatchedUpdate(set={"valid_to": "s.updated_at", "is_current": "false"})
                .execute())
            tgt = s.table(name).select(F.col(key).alias("_k"), F.col("valid_from").alias("_vf"))
            new = chg.filter("operation <> 'D'").join(
                tgt, (F.col(key) == F.col("_k")) & (F.col("_vf") >= F.col("updated_at")), "left_anti")
            shape(new).write.mode("append").saveAsTable(name)
    return handler

# COMMAND ----------

def orders(df, batch_id):
    s = df.sparkSession
    if "coupon_code" not in df.columns:
        df = df.withColumn("coupon_code", F.lit(None).cast("string"))
    df = clean(df).withColumn(
        "reject_reason",
        F.when(F.col("order_id").isNull() | F.col("customer_id").isNull(), "NULL_KEY")
         .when(F.col("order_amount").isNull() | (F.col("order_amount") <= 0), "BAD_AMOUNT"))

    bad = df.filter("reject_reason IS NOT NULL")
    merge(latest(bad, ["order_id", "reject_reason"]), "ops.quarantine_orders",
          ["order_id", "reject_reason"], update=False)

    good = latest(df.filter("reject_reason IS NULL").drop("reject_reason"), ["order_id"], "updated_at")
    known = (s.table(f"{cat}.silver.customers_scd2")
             .select("customer_id").distinct().withColumn("_known", F.lit(True)))
    good = (good.join(known, "customer_id", "left")
            .withColumn("is_unknown_customer", F.col("_known").isNull()).drop("_known"))
    merge(good, "silver.orders", ["order_id"], update_if="s.updated_at > t.updated_at")

def order_items(df, batch_id):
    good = clean(df).filter("quantity > 0 AND unit_price > 0")
    merge(latest(good, ["order_id", "line_number"]), "silver.order_items",
          ["order_id", "line_number"], update=False)

def payments(df, batch_id):
    df = (clean(df).withColumn("amount_num", F.expr("try_cast(amount AS double)"))
          .withColumn("reject_reason",
                      F.when(F.col("amount_num").isNull(), "BAD_AMOUNT")
                       .when(F.col("order_id").isNull(), "NULL_ORDER")))
    bad = df.filter("reject_reason IS NOT NULL").drop("amount_num")
    merge(latest(bad, ["payment_id"]), "ops.quarantine_payments", ["payment_id"], update=False)
    good = (df.filter("reject_reason IS NULL")
            .withColumn("amount", F.col("amount_num"))
            .withColumn("payment_ts", F.to_timestamp("payment_ts"))
            .drop("amount_num", "reject_reason"))
    merge(latest(good, ["payment_id"]), "silver.payments", ["payment_id"], update=False)

def clickstream(df, batch_id):
    merge(latest(clean(df), ["event_id"]), "silver.clickstream", ["event_id"], update=False)

def inventory(df, batch_id):
    df = (clean(df).withColumn("quantity", F.col("quantity").cast("int"))
          .withColumn("event_ts", F.to_timestamp("event_ts")))
    merge(latest(df, ["movement_id"]), "silver.inventory_movements", ["movement_id"], update=False)

def stores(df, batch_id):
    merge(latest(clean(df), ["store_id"]), "silver.stores", ["store_id"])

# COMMAND ----------

# customers must run before orders
run("customers", scd2("customer_id"))
run("products", scd2("product_id"))
run("stores", stores)
run("orders", orders)
run("order_items", order_items)
run("payments", payments)
run("clickstream", clickstream)
run("inventory_movements", inventory)

# COMMAND ----------

# uniqueness check (DQ-07) and row counts
keys = {"orders": ["order_id"], "order_items": ["order_id", "line_number"], "payments": ["payment_id"],
        "clickstream": ["event_id"], "inventory_movements": ["movement_id"]}
for t, k in keys.items():
    df = spark.table(f"{cat}.silver.{t}")
    total = df.count()
    assert total == df.select(*k).distinct().count(), f"Duplicate keys in {t}"
    print(t, total)
