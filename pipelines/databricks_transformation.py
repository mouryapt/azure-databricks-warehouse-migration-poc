#!/usr/bin/env python3
"""
Databricks Transformation Pipeline
PySpark jobs for medallion architecture transformations:
Bronze (raw Parquet) → Silver (Delta, cleansed) → Gold (Delta, aggregated)

Designed to run on Azure Databricks as a job or notebook.
Replaces legacy Business Objects Data Services (BODI) ETL jobs.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    LongType, DoubleType, DateType, TimestampType, BooleanType
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from typing import List, Dict, Optional, Tuple
import logging

logger = logging.getLogger(__name__)


def get_spark() -> SparkSession:
    """Get or create a Spark session configured for Delta Lake."""
    return (
        SparkSession.builder
        .appName("BO_Warehouse_Migration")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )


# ── Bronze Layer: Raw Ingestion ───────────────────────────────────────────────

def read_bronze_parquet(
    spark: SparkSession,
    storage_account: str,
    container: str,
    schema_name: str,
    table_name: str,
    execution_date: str
) -> DataFrame:
    """
    Read raw Parquet files from ADLS Gen2 Bronze layer.
    Path pattern: abfss://bronze@{account}.dfs.core.windows.net/{schema}/{table}/{date}/
    """
    path = (
        f"abfss://{container}@{storage_account}.dfs.core.windows.net"
        f"/{schema_name}/{table_name}/{execution_date.replace('-', '/')}/"
    )
    logger.info(f"Reading bronze data from: {path}")
    df = spark.read.parquet(path)
    return df.withColumn("_bronze_load_ts", F.current_timestamp())


# ── Silver Layer: Cleansing and Type Casting ──────────────────────────────────

def apply_silver_transformations(df: DataFrame, table_config: Dict) -> DataFrame:
    """
    Apply cleansing, deduplication, and type casting for Silver layer.
    """
    # 1. Remove exact duplicates
    primary_keys = table_config.get("primary_keys", [])
    if primary_keys:
        window = Window.partitionBy(primary_keys).orderBy(F.col("_extracted_at").desc())
        df = (
            df.withColumn("_row_num", F.row_number().over(window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )
    else:
        df = df.dropDuplicates()

    # 2. Standardise null strings
    string_cols = [c.name for c in df.schema.fields if isinstance(c.dataType, StringType)]
    for col in string_cols:
        df = df.withColumn(col, F.when(
            F.col(col).isin("", "NULL", "null", "N/A", "n/a", "None"),
            F.lit(None)
        ).otherwise(F.col(col)))

    # 3. Trim string columns
    for col in string_cols:
        df = df.withColumn(col, F.trim(F.col(col)))

    # 4. Add audit columns
    df = (
        df.withColumn("_silver_load_ts", F.current_timestamp())
          .withColumn("_source_system", F.lit("bo_warehouse"))
    )

    # 5. Apply business rules from config
    for rule in table_config.get("business_rules", []):
        df = df.filter(rule)

    return df


def write_silver_delta(
    spark: SparkSession,
    df: DataFrame,
    catalog: str,
    schema: str,
    table_name: str,
    merge_keys: List[str],
    partition_by: Optional[List[str]] = None
):
    """
    Write/merge DataFrame to Silver Delta Lake table.
    Uses MERGE INTO for incremental loads to handle updates and inserts.
    """
    full_table_name = f"{catalog}.{schema}.{table_name}"

    if DeltaTable.isDeltaTable(spark, f"/{catalog}/{schema}/{table_name}"):
        # Incremental MERGE
        logger.info(f"Merging into Silver table: {full_table_name}")
        delta_table = DeltaTable.forName(spark, full_table_name)
        merge_condition = " AND ".join(
            f"target.{k} = source.{k}" for k in merge_keys
        )
        (
            delta_table.alias("target")
            .merge(df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        # Initial full load
        logger.info(f"Initial write to Silver table: {full_table_name}")
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.saveAsTable(full_table_name)

    # Optimise after write
    spark.sql(f"OPTIMIZE {full_table_name}")
    logger.info(f"Silver table {full_table_name} optimised.")


# ── Gold Layer: Business Aggregations ────────────────────────────────────────

def build_gold_sales_summary(
    spark: SparkSession,
    catalog: str,
    silver_schema: str,
    gold_schema: str
) -> DataFrame:
    """
    Build Gold layer Sales Summary — replaces key Business Objects universe query.
    Aggregates fact_sales with dimensions for dashboard consumption.
    """
    fact_sales = spark.table(f"{catalog}.{silver_schema}.fact_sales")
    dim_product = spark.table(f"{catalog}.{silver_schema}.dim_product")
    dim_customer = spark.table(f"{catalog}.{silver_schema}.dim_customer")

    gold_df = (
        fact_sales
        .join(dim_product, on="product_id", how="left")
        .join(dim_customer, on="customer_id", how="left")
        .groupBy(
            F.date_trunc("month", F.col("sale_date")).alias("sale_month"),
            F.col("category"),
            F.col("region"),
            F.col("segment")
        )
        .agg(
            F.sum("amount").alias("total_revenue"),
            F.count("sale_id").alias("transaction_count"),
            F.avg("amount").alias("avg_transaction_value"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.max("sale_date").alias("last_sale_date")
        )
        .withColumn("_gold_load_ts", F.current_timestamp())
    )

    gold_table = f"{catalog}.{gold_schema}.sales_monthly_summary"
    gold_df.write.format("delta").mode("overwrite").saveAsTable(gold_table)
    spark.sql(f"OPTIMIZE {gold_table} ZORDER BY (sale_month, category, region)")
    logger.info(f"Gold table written: {gold_table}")
    return gold_df


def build_gold_product_performance(
    spark: SparkSession,
    catalog: str,
    silver_schema: str,
    gold_schema: str
) -> DataFrame:
    """
    Build Gold layer Product Performance — replaces legacy BO Sales Analysis report universe.
    """
    fact_sales = spark.table(f"{catalog}.{silver_schema}.fact_sales")
    dim_product = spark.table(f"{catalog}.{silver_schema}.dim_product")

    # Running totals using window functions (replaces BO RunningSum aggregate)
    product_window = Window.partitionBy("category").orderBy("sale_date").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    gold_df = (
        fact_sales
        .join(dim_product, on="product_id", how="left")
        .withColumn("sale_month", F.date_trunc("month", F.col("sale_date")))
        .groupBy("product_id", "product_name", "category", "subcategory", "sale_month")
        .agg(
            F.sum("amount").alias("monthly_revenue"),
            F.count("sale_id").alias("monthly_transactions")
        )
        .withColumn("ytd_revenue", F.sum("monthly_revenue").over(product_window))
        .withColumn("_gold_load_ts", F.current_timestamp())
    )

    gold_table = f"{catalog}.{gold_schema}.product_performance"
    gold_df.write.format("delta").mode("overwrite").saveAsTable(gold_table)
    logger.info(f"Gold table written: {gold_table}")
    return gold_df


# ── Data Quality Checks ───────────────────────────────────────────────────────

def run_data_quality_checks(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    checks: List[Dict]
) -> Tuple[bool, List[Dict]]:
    """
    Run data quality checks against a DataFrame.
    Returns (passed, list of failed checks).
    """
    results = []
    passed = True

    for check in checks:
        check_name = check["name"]
        check_type = check["type"]

        if check_type == "not_null":
            col = check["column"]
            null_count = df.filter(F.col(col).isNull()).count()
            result = {"check": check_name, "type": check_type, "column": col, "null_count": null_count}
            if null_count > check.get("threshold", 0):
                result["status"] = "FAILED"
                passed = False
            else:
                result["status"] = "PASSED"

        elif check_type == "row_count":
            count = df.count()
            min_rows = check.get("min_rows", 1)
            result = {"check": check_name, "type": check_type, "row_count": count}
            if count < min_rows:
                result["status"] = "FAILED"
                passed = False
            else:
                result["status"] = "PASSED"

        elif check_type == "unique":
            col = check["column"]
            total = df.count()
            distinct = df.select(col).distinct().count()
            result = {"check": check_name, "type": check_type, "column": col, "total": total, "distinct": distinct}
            if total != distinct:
                result["status"] = "FAILED"
                passed = False
            else:
                result["status"] = "PASSED"

        elif check_type == "value_range":
            col = check["column"]
            min_val = check.get("min")
            max_val = check.get("max")
            out_of_range = df.filter(
                (F.col(col) < min_val) | (F.col(col) > max_val)
            ).count()
            result = {"check": check_name, "type": check_type, "column": col, "out_of_range": out_of_range}
            if out_of_range > 0:
                result["status"] = "FAILED"
                passed = False
            else:
                result["status"] = "PASSED"

        else:
            result = {"check": check_name, "type": check_type, "status": "SKIPPED", "reason": "Unknown check type"}

        results.append(result)
        logger.info(f"DQ [{table_name}] {check_name}: {result['status']}")

    return passed, results


# ── Orchestration Entry Point ─────────────────────────────────────────────────

def run_bronze_to_silver_pipeline(
    spark: SparkSession,
    config: Dict,
    execution_date: str
):
    """
    Main orchestration for Bronze → Silver transformation.
    Called by ADF via Databricks Notebook Activity.
    """
    storage_account = config["adls"]["storage_account"]
    catalog = config["databricks"]["catalog"]
    silver_schema = config["databricks"]["silver_schema"]

    tables = config.get("tables", [])
    success_count = 0
    failure_count = 0

    for table_config in tables:
        table_name = table_config["name"]
        try:
            logger.info(f"Processing table: {table_name}")

            # Read from Bronze
            df_bronze = read_bronze_parquet(
                spark, storage_account, "bronze",
                table_config.get("source_schema", "dbo"),
                table_name, execution_date
            )

            # Apply Silver transformations
            df_silver = apply_silver_transformations(df_bronze, table_config)

            # Data quality checks
            dq_checks = table_config.get("data_quality_checks", [])
            if dq_checks:
                passed, results = run_data_quality_checks(spark, df_silver, table_name, dq_checks)
                if not passed:
                    logger.warning(f"DQ failures for {table_name}: {[r for r in results if r['status'] == 'FAILED']}")

            # Write to Silver Delta
            write_silver_delta(
                spark, df_silver, catalog, silver_schema,
                table_name,
                merge_keys=table_config.get("primary_keys", ["id"]),
                partition_by=table_config.get("partition_by", [])
            )

            success_count += 1
            logger.info(f"Table {table_name} processed successfully.")

        except Exception as e:
            logger.error(f"Failed to process table {table_name}: {e}", exc_info=True)
            failure_count += 1

    logger.info(f"Pipeline complete. Success: {success_count}, Failed: {failure_count}")
    return {"success": success_count, "failed": failure_count}


if __name__ == "__main__":
    # When run directly (e.g., in local test mode)
    import sys
    import yaml

    if len(sys.argv) < 2:
        print("Usage: databricks_transformation.py <config_path> [execution_date]")
        sys.exit(1)

    config_path = sys.argv[1]
    exec_date = sys.argv[2] if len(sys.argv) > 2 else "2024-01-01"

    with open(config_path) as f:
        cfg = yaml.safe_load(f)

    spark = get_spark()
    result = run_bronze_to_silver_pipeline(spark, cfg, exec_date)
    print(f"Result: {result}")
