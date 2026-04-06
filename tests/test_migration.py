#!/usr/bin/env python3
"""
Unit tests for the BO Warehouse Migration POC components.
Tests SQL transpiler, schema extractor, and Delta Lake converter logic.
"""

import json
import pytest
import sys
import os
import tempfile
import yaml
from pathlib import Path
from unittest.mock import MagicMock, patch

# Add parent dirs to path
repo_root = Path(__file__).parent.parent
sys.path.insert(0, str(repo_root))

from migration.sql_transpiler import BOSQLTranspiler, TranspileResult
from migration.bo_schema_extractor import (
    BOSchemaExtractor, BOTable, BOJoin, BOObject, BOUniverse, BOReport
)
from migration.delta_lake_converter import (
    DeltaLakeConverter, DeltaTableSpec, ColumnDef
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

SAMPLE_CONFIG = {
    "output_dir": "test_schemas",
    "databricks": {
        "catalog": "test_catalog",
        "bronze_schema": "bronze",
        "silver_schema": "silver",
        "gold_schema": "gold"
    },
    "adls": {"storage_account": "testaccount"},
    "tables": []
}


@pytest.fixture
def tmp_config(tmp_path):
    config_file = tmp_path / "migration_config.yaml"
    with open(config_file, "w") as f:
        yaml.dump(SAMPLE_CONFIG, f)
    return str(config_file)


@pytest.fixture
def transpiler():
    return BOSQLTranspiler()


@pytest.fixture
def converter(tmp_config):
    return DeltaLakeConverter(tmp_config)


# ── SQL Transpiler Tests ──────────────────────────────────────────────────────

class TestBOSQLTranspiler:

    def test_transpile_top_to_limit(self, transpiler):
        sql = "SELECT TOP 100 id, name FROM dbo.customers"
        result = transpiler.transpile(sql)
        assert "LIMIT 100" in result.transpiled_sql
        assert "TOP" not in result.transpiled_sql
        assert "Converted" in " ".join(result.warnings) or result.warnings

    def test_transpile_current_date(self, transpiler):
        sql = "SELECT CurrentDate(), id FROM dbo.orders"
        result = transpiler.transpile(sql)
        assert "CURRENT_DATE()" in result.transpiled_sql

    def test_transpile_at_prompt(self, transpiler):
        sql = "SELECT * FROM dbo.sales WHERE region = @Prompt('Select Region','A','Region',Mono,Free)"
        result = transpiler.transpile(sql)
        assert "@Prompt" not in result.transpiled_sql
        assert ":" in result.transpiled_sql  # converted to parameter
        assert len(result.warnings) > 0

    def test_transpile_function_length(self, transpiler):
        sql = "SELECT Length(customer_name), customer_id FROM dbo.dim_customer"
        result = transpiler.transpile(sql)
        assert "LENGTH(" in result.transpiled_sql.upper()

    def test_transpile_function_year(self, transpiler):
        sql = "SELECT Year(sale_date), SUM(amount) FROM dbo.fact_sales GROUP BY Year(sale_date)"
        result = transpiler.transpile(sql)
        assert "YEAR(" in result.transpiled_sql.upper()

    def test_transpile_date_literal_ddmmyyyy(self, transpiler):
        sql = "SELECT * FROM dbo.sales WHERE sale_date > '01/01/2024'"
        result = transpiler.transpile(sql)
        assert "DATE '2024-01-01'" in result.transpiled_sql

    def test_transpile_sum_aggregate(self, transpiler):
        sql = "SELECT Sum(amount) FROM dbo.fact_sales"
        result = transpiler.transpile(sql)
        assert "SUM(" in result.transpiled_sql.upper()

    def test_transpile_at_variable(self, transpiler):
        sql = "SELECT @Variable('CURRENT_YEAR') AS yr FROM dbo.dim_date"
        result = transpiler.transpile(sql)
        assert "@Variable" not in result.transpiled_sql
        assert "${var." in result.transpiled_sql

    def test_transpile_remove_aggregate_awareness(self, transpiler):
        sql = "@AggregateAwareness(Sum(fact.amount)) SELECT id FROM fact"
        result = transpiler.transpile(sql)
        assert "@AggregateAwareness" not in result.transpiled_sql

    def test_manual_review_flag_for_running_sum(self, transpiler):
        sql = "SELECT RunningSum(amount) FROM dbo.fact_sales"
        result = transpiler.transpile(sql)
        assert result.manual_review_required is True

    def test_transpile_batch(self, transpiler):
        queries = [
            "SELECT TOP 10 id FROM dbo.t",
            "SELECT CurrentDate() FROM dbo.d",
            "SELECT Length(name) FROM dbo.c"
        ]
        results = transpiler.transpile_batch(queries)
        assert len(results) == 3
        assert all(isinstance(r, TranspileResult) for r in results)

    def test_transpile_returns_transpile_result(self, transpiler):
        result = transpiler.transpile("SELECT id FROM dbo.t")
        assert isinstance(result, TranspileResult)
        assert result.original_sql is not None
        assert result.transpiled_sql is not None

    def test_whitespace_cleaned(self, transpiler):
        sql = "SELECT   id,    name   FROM   dbo.table1"
        result = transpiler.transpile(sql)
        assert "  " not in result.transpiled_sql

    def test_table_name_qualified(self, transpiler):
        transpiler_with_catalog = BOSQLTranspiler(schema_catalogue={
            "target_catalog": "main",
            "target_schema": "silver"
        })
        sql = "SELECT id FROM dbo.fact_sales"
        result = transpiler_with_catalog.transpile(sql)
        assert "main.silver.fact_sales" in result.transpiled_sql


# ── Delta Lake Converter Tests ────────────────────────────────────────────────

class TestDeltaLakeConverter:

    def test_map_varchar_to_string(self, converter):
        assert converter.map_column_type("varchar") == "STRING"
        assert converter.map_column_type("nvarchar(255)") == "STRING"

    def test_map_int_types(self, converter):
        assert converter.map_column_type("int") == "INT"
        assert converter.map_column_type("bigint") == "BIGINT"
        assert converter.map_column_type("smallint") == "SMALLINT"

    def test_map_decimal(self, converter):
        assert converter.map_column_type("decimal") == "DECIMAL(38,18)"
        assert converter.map_column_type("money") == "DECIMAL(19,4)"

    def test_map_date_types(self, converter):
        assert converter.map_column_type("date") == "DATE"
        assert converter.map_column_type("datetime") == "TIMESTAMP"
        assert converter.map_column_type("datetime2") == "TIMESTAMP"

    def test_map_bit_to_boolean(self, converter):
        assert converter.map_column_type("bit") == "BOOLEAN"

    def test_map_unknown_type_defaults_string(self, converter):
        assert converter.map_column_type("custom_type") == "STRING"

    def test_infer_partition_by_date_column(self, converter):
        columns = [
            {"name": "sale_id", "type": "int"},
            {"name": "sale_date", "type": "date"},
            {"name": "amount", "type": "decimal"}
        ]
        partitions = converter.infer_partition_columns(columns)
        assert "sale_date" in partitions

    def test_infer_partition_by_category_fallback(self, converter):
        columns = [
            {"name": "product_id", "type": "int"},
            {"name": "category", "type": "varchar"},
            {"name": "price", "type": "decimal"}
        ]
        partitions = converter.infer_partition_columns(columns)
        assert "category" in partitions

    def test_infer_zordering_includes_primary_key(self, converter):
        columns = [{"name": "sale_id"}, {"name": "sale_date"}, {"name": "amount"}]
        pk = ["sale_id"]
        zordering = converter.infer_zordering_columns(columns, pk)
        assert "sale_id" in zordering

    def test_convert_table_produces_delta_spec(self, converter):
        table_meta = {
            "name": "FACT_SALES",
            "columns": [
                {"name": "sale_id", "type": "int", "nullable": False},
                {"name": "product_id", "type": "int"},
                {"name": "sale_date", "type": "date"},
                {"name": "amount", "type": "decimal"}
            ],
            "primary_keys": ["sale_id"],
            "estimated_rows": 1000000
        }
        spec = converter.convert_table(table_meta)
        assert isinstance(spec, DeltaTableSpec)
        assert spec.table_name == "fact_sales"
        assert spec.catalog == "test_catalog"
        assert spec.schema == "silver"
        assert len(spec.columns) == 4

    def test_convert_fact_table_uses_incremental_merge(self, converter):
        table_meta = {
            "name": "FACT_ORDERS",
            "columns": [{"name": "order_id", "type": "int"}],
            "primary_keys": ["order_id"]
        }
        spec = converter.convert_table(table_meta)
        assert spec.load_strategy == "INCREMENTAL_MERGE"

    def test_generate_delta_ddl_contains_table_name(self, converter):
        table_meta = {
            "name": "DIM_CUSTOMER",
            "columns": [
                {"name": "customer_id", "type": "int", "nullable": False},
                {"name": "customer_name", "type": "varchar"}
            ],
            "primary_keys": ["customer_id"]
        }
        spec = converter.convert_table(table_meta)
        ddl = converter.generate_delta_ddl(spec)
        assert "dim_customer" in ddl.lower()
        assert "CREATE TABLE" in ddl

    def test_generate_merge_statement_contains_merge_keys(self, converter):
        table_meta = {
            "name": "FACT_SALES",
            "columns": [
                {"name": "sale_id", "type": "int"},
                {"name": "amount", "type": "decimal"}
            ],
            "primary_keys": ["sale_id"]
        }
        spec = converter.convert_table(table_meta)
        merge_sql = converter.generate_merge_statement(spec, "bronze_staging.v_fact_sales")
        assert "MERGE INTO" in merge_sql
        assert "sale_id" in merge_sql
        assert "WHEN MATCHED THEN UPDATE" in merge_sql
        assert "WHEN NOT MATCHED THEN INSERT" in merge_sql

    def test_generate_zordering_statement(self, converter):
        table_meta = {
            "name": "FACT_SALES",
            "columns": [{"name": "sale_id", "type": "int"}, {"name": "sale_date", "type": "date"}],
            "primary_keys": ["sale_id"]
        }
        spec = converter.convert_table(table_meta)
        opt_sql = converter.generate_zordering_statement(spec)
        assert "OPTIMIZE" in opt_sql

    def test_complexity_low(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = MagicMock()
        universe.tables = [MagicMock()] * 5
        universe.joins = [MagicMock()] * 5
        universe.objects = [MagicMock()] * 10
        assert extractor._assess_complexity(universe) == "LOW"

    def test_complexity_high(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = MagicMock()
        universe.tables = [MagicMock()] * 30
        universe.joins = [MagicMock()] * 40
        universe.objects = [MagicMock()] * 80
        assert extractor._assess_complexity(universe) == "HIGH"


# ── BO Schema Extractor Tests ─────────────────────────────────────────────────

class TestBOSchemaExtractor:

    SAMPLE_UNIVERSE_XML = """<?xml version="1.0"?>
<Universe>
    <Name>Test_Universe</Name>
    <Connection><Name>test_connection</Name></Connection>
    <Tables>
        <Table name="FACT_SALES" schema="dbo">
            <Column name="sale_id" pk="true"/>
            <Column name="product_id"/>
            <Column name="amount"/>
        </Table>
        <Table name="DIM_PRODUCT" schema="dbo">
            <Column name="product_id" pk="true"/>
            <Column name="product_name"/>
        </Table>
    </Tables>
    <Joins>
        <Join left_table="FACT_SALES" left_col="product_id" right_table="DIM_PRODUCT" right_col="product_id" type="INNER" cardinality="N-1"/>
    </Joins>
    <Objects>
        <Object name="Revenue" type="measure">
            <SQL>SUM(FACT_SALES.amount)</SQL>
        </Object>
        <Object name="Product Name" type="dimension">
            <SQL>DIM_PRODUCT.product_name</SQL>
        </Object>
    </Objects>
</Universe>"""

    def test_extract_universe_name(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        assert universe.name == "Test_Universe"

    def test_extract_universe_connection(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        assert universe.connection_name == "test_connection"

    def test_extract_tables(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        assert len(universe.tables) == 2
        table_names = [t.name for t in universe.tables]
        assert "FACT_SALES" in table_names
        assert "DIM_PRODUCT" in table_names

    def test_extract_joins(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        assert len(universe.joins) == 1
        assert universe.joins[0].left_table == "FACT_SALES"
        assert universe.joins[0].join_type == "INNER"

    def test_extract_objects(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        assert len(universe.objects) == 2
        obj_names = [o.name for o in universe.objects]
        assert "Revenue" in obj_names

    def test_catalogue_universe(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        catalogue = extractor.catalogue_universe(universe)
        assert catalogue["table_count"] == 2
        assert catalogue["join_count"] == 1
        assert catalogue["object_count"] == 2
        assert "migration_complexity" in catalogue

    def test_save_catalogue(self, tmp_config, tmp_path):
        config = yaml.safe_load(open(tmp_config))
        config["output_dir"] = str(tmp_path)
        new_config = tmp_path / "config.yaml"
        with open(new_config, "w") as f:
            yaml.dump(config, f)

        extractor = BOSchemaExtractor(str(new_config))
        catalogue = {"universe_name": "test", "table_count": 1}
        path = extractor.save_catalogue(catalogue, "test_catalogue.json")
        assert Path(path).exists()

    def test_generate_migration_report(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        catalogues = [
            {"universe_name": "U1", "table_count": 5, "join_count": 4, "object_count": 20, "migration_complexity": "LOW"},
            {"universe_name": "U2", "table_count": 30, "join_count": 25, "object_count": 90, "migration_complexity": "HIGH"}
        ]
        report = extractor.generate_migration_report(catalogues)
        assert report["total_universes"] == 2
        assert report["total_tables"] == 35
        assert "U2" in report["high_complexity_universes"]

    def test_complexity_low_universe(self, tmp_config):
        extractor = BOSchemaExtractor(tmp_config)
        universe = extractor.extract_universe(self.SAMPLE_UNIVERSE_XML)
        complexity = extractor._assess_complexity(universe)
        assert complexity == "LOW"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
