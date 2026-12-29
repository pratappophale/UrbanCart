# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold: dimensions, fact and aggregates (full batch rebuild)

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "urbancart_dev")
cat = dbutils.widgets.get("catalog")
S = lambda t: spark.table(f"{cat}.silver.{t}")

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{cat}.gold.{name}")
    print(name, spark.table(f"{cat}.gold.{name}").count())

# COMMAND ----------

orders, items = S("orders"), S("order_items")
cust, prod = S("customers_scd2"), S("products_scd2")

save(cust.drop("email", "phone"), "dim_customer")
save(prod, "dim_product")
save(S("stores"), "dim_store")
save(orders.select(F.to_date("order_ts").alias("date")).distinct()
     .withColumn("day_name", F.date_format("date", "EEEE")), "dim_date")

# COMMAND ----------

def valid_at(alias, key):
    return ((F.col(f"o.{key[0]}") == F.col(f"{alias}.{key[1]}")) &
            (F.col("o.order_ts") >= F.col(f"{alias}.valid_from")) &
            (F.col(f"{alias}.valid_to").isNull() | (F.col("o.order_ts") < F.col(f"{alias}.valid_to"))))

base = items.alias("i").join(orders.alias("o"), "order_id")
p_cond = ((F.col("i.product_id") == F.col("p.product_id")) &
          (F.col("o.order_ts") >= F.col("p.valid_from")) &
          (F.col("p.valid_to").isNull() | (F.col("o.order_ts") < F.col("p.valid_to"))))

fact = (base.join(prod.alias("p"), p_cond, "left")
        .join(cust.alias("c"), valid_at("c", ("customer_id", "customer_id")), "left")
        .select("order_id", "i.line_number", "o.order_ts", "o.order_status", "o.store_id",
                "o.customer_id", F.col("c.valid_from").alias("customer_version_from"),
                "c.segment", "i.product_id", "p.category", "i.quantity",
                F.col("i.line_amount").alias("revenue"),
                F.round(F.col("i.line_amount") - F.col("i.quantity") * F.col("p.cost_price"), 2).alias("margin")))
save(fact, "fact_sales")

# COMMAND ----------

save(spark.table(f"{cat}.gold.fact_sales").filter("order_status <> 'CANCELLED'")
     .groupBy("store_id", "category", F.date_trunc("hour", "order_ts").alias("sales_hour"))
     .agg(F.countDistinct("order_id").alias("orders"), F.sum("quantity").alias("units"),
          F.round(F.sum("revenue"), 2).alias("revenue")), "agg_sales_hourly")

# COMMAND ----------

pay = S("payments").groupBy("order_id").agg(
    F.sum(F.when(F.col("payment_status") == "SUCCESS", F.col("amount"))).alias("paid_amount"),
    F.count("*").alias("payment_count"))
rec = (orders.select("order_id", "order_amount").join(pay, "order_id", "full")
       .withColumn("status",
                   F.when(F.col("order_amount").isNull(), "NO_ORDER")
                    .when(F.col("payment_count").isNull(), "NO_PAYMENT")
                    .when(F.col("paid_amount").isNull(), "FAILED")
                    .when(F.abs(F.col("paid_amount") - F.col("order_amount")) > 0.01, "AMOUNT_MISMATCH")
                    .otherwise("MATCHED")))
save(rec, "payment_reconciliation")

# COMMAND ----------

save(S("inventory_movements")
     .groupBy("store_id", "product_id", F.to_date("event_ts").alias("date"))
     .agg(F.sum("quantity").alias("net_units")), "agg_inventory_movement")

stage = lambda e: F.countDistinct(F.when(F.col("event_type") == e, F.col("session_id"))).alias(e)
save(S("clickstream").groupBy(F.to_date("event_ts").alias("date"), "device")
     .agg(stage("page_view"), stage("add_to_cart"), stage("checkout")), "agg_funnel_daily")
