import argparse
import json
import logging
import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s | %(levelname)s | %(message)s",
)

def clear_gold_partition(report_date: str, db_cfg: dict) -> None:
    conn = psycopg2.connect(
        host = db_cfg["host"],
        port = db_cfg["port"],
        user = db_cfg["user"],
        password = db_cfg["password"],
        dbname = db_cfg["dbname"],
    )
    
    try: 
        with conn:
            with conn.cursor() as cur: 
                cur.execute("DELETE FROM gold_daily_category_funnel WHERE report_date = %s;", (report_date,))
                cur.execute("DELETE FROM gold_customer_rfm WHERE report_date = %s;", (report_date,))
    finally:
        conn.close()

def run_medallion_job(process_date: str) -> None:
    bronze_file = f"/data_lake/bronze/dt={process_date}/events.jsonl"
    silver_clean_dir = f"/data_lake/silver/clean_events/dt={process_date}"
    silver_quarantine_dir = f"/data_lake/silver/quarantine/dt={process_date}"
    metrics_dir = f"/data_lake/metrics/dt={process_date}"
    os.makedirs(metrics_dir, exist_ok = True)

    db_cfg = {
        "host": os.getenv("POSTGRES_HOST", "postgres_dw"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "ecommerce_dw"),
        "user": os.getenv("POSTGRES_USER", "serhat_bde"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    jdbc_url = f"jdbc:postgresql://{db_cfg['host']}:{db_cfg['port']}/{db_cfg['dbname']}"

    spark = (
        SparkSession.builder.appName(f"Ecommerce_Medallion_{process_date}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("category", StringType(), True),
        StructField("city", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("event_ts", StringType(), True),
    ])

    df_bronze = spark.read.schema(schema).json(bronze_file)
    bronze_count = df_bronze.count()


    df_dedup = df_bronze.dropDuplicates(["event_id"])

    df_tagged = df_dedup.withColumn(
        "reject_reason",
        F.when(F.col("user_id").isNull(), F.lit("MISSING_USER"))
        .when(
            (F.col("event_type") == "purchase") & (F.col("amount").isNull() | (F.col("amount") <= 0)),
            F.lit("INVALID_PURCHASE_AMOUNT"),
        )
        .otherwise(F.lit(None))
    )

    df_quarantine = df_tagged.filter(F.col("reject_reason").isNotNull())
    quarantine_count = df_quarantine.count()
    df_quarantine.write.mode("overwrite").parquet(silver_quarantine_dir)

    df_silver = df_tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason").cache()
    clean_count = df_silver.count()
    df_silver.write.mode("overwrite").parquet(silver_clean_dir)

    df_funnel = (
        df_silver.groupBy("category")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("int").alias("views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).cast("int").alias("add_to_carts"),
            F.sum(F.when((F.col("event_type") == "purchase") & (F.col("order_status") == "completed"), 1).otherwise(0)).cast("int").alias("completed_orders"),
            F.sum(F.when((F.col("event_type") == "purchase") & (F.col("order_status") == "returned"), 1).otherwise(0)).cast("int").alias("returned_orders"),
            F.round(
                F.sum(
                    F.when(
                        (F.col("event_type") == "purchase") & (F.col("order_status") == "completed"),
                        F.col("amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("net_revenue")
        )
        .withColumn(
            "conversion_rate_pct",
            F.when(F.col("views") > 0, F.round(F.lit(100.0) * F.col("completed_orders") / F.col("views"), 2))
            .otherwise(F.lit(0.0))
        )
        .withColumn("report_date", F.to_date(F.lit(process_date)))
        .select(
            "report_date",
            "category",
            "views",
            "add_to_carts",
            "completed_orders",
            "returned_orders",
            "conversion_rate_pct",
            "net_revenue"
        )
    )


    df_all_puchase = (
        spark.read.parquet("/data_lake/silver/clean_events")
        .filter(
            (F.col("dt") <= F.lit(process_date))
            & (F.col("event_type") == "purchase")
            & (F.col("order_status") == "completed")
            & (~F.col("user_id").startswith("wm_"))
        )
    )

    df_rfm = (
        df_all_puchase.groupBy("user_id")
        .agg(
            F.first("city").alias("city"),
            F.datediff(F.to_date(F.lit(process_date)), F.max(F.to_date("dt"))).cast("int").alias("recency_days"),
            F.count("*").cast("int").alias("frequency_orders"),
            F.round(F.sum("amount"), 2).alias("monetary_spend")
        )
        .withColumn(
            "rfm_segment",
            F.when((F.col("frequency_orders") >= 4) & (F.col("monetary_spend") >= 10000), F.lit("Champions"))
            .when((F.col("frequency_orders") >= 2) & (F.col("monetary_spend") >= 3500), F.lit("Loyal"))
            .when(F.col("recency_days") > 7, F.lit("At Risk")).otherwise(F.lit("Potential"))
        )
        .withColumn("report_date", F.to_date(F.lit(process_date)))
        .select(
            "report_date", 
            "user_id",
            "city",
            "recency_days",
            "frequency_orders", 
            "monetary_spend",
            "rfm_segment"
        )
    )

    # Idempotent PostgreSQL Write
    clear_gold_partition(process_date, db_cfg)

    for df_out, table_name in [
        (df_funnel, "gold_daily_category_funnel"),
        (df_rfm, "gold_customer_rfm")
    ]:
        (
            df_out.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table_name)
            .option("user", db_cfg["user"])
            .option("password", db_cfg["password"])
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )
    
    # Airflow Kalite Kapısı için küçük JSON özetini kaydet
    metrics = {
        "report_date": process_date,
        "bronze_rows": int(bronze_count),
        "clean_silver_rows": int(clean_count),
        "quarantined_rows": int(quarantine_count)
    }

    with open(f"{metrics_dir}/spark_metrics.json", "w", encoding = "utf-8") as mf:
        json.dump(metrics, mf, indent = 2)

    logging.info(f"Medallion PySpark tamamlandı -> {metrics}")
    df_silver.unpersist()
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--process-date", required = True)
    args = parser.parse_args()
    run_medallion_job(args.process_date)