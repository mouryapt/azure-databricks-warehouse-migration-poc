#!/usr/bin/env python3
"""
Delta Lake Converter
Converts legacy Business Objects data warehouse tables to Delta Lake format.

Features:
- Schema mapping from SQL Server types to Delta/Spark types
- Partition strategy recommendation based on table characteristics
- Z-ordering column selection for query optimisation
- Medallion architecture (Bronze → Silver → Gold) setup
- Incremental merge (MERGE INTO) pattern generation
"""

import json
import yaml
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple
from pathlib import Path


# ── SQL Server to Delta/Spark type mapping ───────────────────────────────────

SQLSERVER_TO_DELTA_TYPES = {
    "bigint": "BIGINT",
    "int": "INT",
    "smallint": "SMALLINT",
    "tinyint": "TINYINT",
    "bit": "BOOLEAN",
    "decimal": "DECIMAL(38,18)",
    "numeric": "DECIMAL(38,18)",
    "money": "DECIMAL(19,4)",
    "smallmoney": "DECIMAL(10,4)",
    "float": "DOUBLE",
    "real": "FLOAT",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "datetime2": "TIMESTAMP",
    "smalldatetime": "TIMESTAMP",
    "time": "STRING",
    "char": "STRING",
    "varchar": "STRING",
    "nchar": "STRING",
    "nvarchar": "STRING",
    "text": "STRING",
    "ntext": "STRING",
    "binary": "BINARY",
    "varbinary": "BINARY",
    "uniqueidentifier": "STRING",
    "xml": "STRING",
    "geography": "STRING",
    "geometry": "STRING",
}


@dataclass
class ColumnDef:
    """A column definition with source and target types."""
    name: str
    source_type: str
    delta_type: str
    nullable: bool = True
    is_partition_col: bool = False
    is_zordering_col: bool = False
    comment: str = ""


@dataclass
class DeltaTableSpec:
    """Complete specification for a Delta Lake table."""
    catalog: str
    schema: str
    table_name: str
    columns: List[ColumnDef]
    partition_by: List[str]
    zordering_by: List[str]
    table_properties: Dict[str, str]
    merge_keys: List[str]
    load_strategy: str  # FULL, INCREMENTAL_MERGE, APPEND
    source_table: str
    estimated_row_count: int = 0
    comment: str = ""


class DeltaLakeConverter:
    """
    Converts legacy warehouse table schemas to Delta Lake specifications
    and generates the DDL and MERGE INTO statements needed for migration.
    """

    def __init__(self, config_path: str):
        with open(config_path, "r") as f:
            self.config = yaml.safe_load(f)
        self.target_catalog = self.config.get("databricks", {}).get("catalog", "main")
        self.bronze_schema = self.config.get("databricks", {}).get("bronze_schema", "bronze")
        self.silver_schema = self.config.get("databricks", {}).get("silver_schema", "silver")
        self.gold_schema = self.config.get("databricks", {}).get("gold_schema", "gold")

    def map_column_type(self, sql_server_type: str) -> str:
        """Map a SQL Server column type to Delta/Spark equivalent."""
        base_type = sql_server_type.split("(")[0].lower().strip()
        return SQLSERVER_TO_DELTA_TYPES.get(base_type, "STRING")

    def infer_partition_columns(self, columns: List[Dict]) -> List[str]:
        """
        Infer best partition columns from table schema.
        Prioritises date columns, then high-cardinality categoricals.
        """
        date_cols = [c["name"] for c in columns
                     if any(t in c.get("type", "").lower()
                            for t in ["date", "datetime", "timestamp"])]
        if date_cols:
            return [date_cols[0]]  # Partition by first date column

        # Fall back to columns likely to be categorical partitions
        category_keywords = ["year", "month", "region", "country", "status", "type", "category"]
        for col in columns:
            if any(kw in col["name"].lower() for kw in category_keywords):
                return [col["name"]]

        return []

    def infer_zordering_columns(self, columns: List[Dict], primary_keys: List[str]) -> List[str]:
        """
        Select Z-ordering columns for query optimisation.
        Prioritises primary keys and commonly-filtered columns.
        """
        zordering = list(primary_keys[:2])  # Always Z-order on PKs (up to 2)

        filter_keywords = ["id", "date", "code", "key", "ref"]
        for col in columns:
            col_name = col["name"].lower()
            if col_name not in [z.lower() for z in zordering]:
                if any(kw in col_name for kw in filter_keywords):
                    zordering.append(col["name"])
                    if len(zordering) >= 4:
                        break

        return zordering

    def generate_delta_ddl(self, spec: DeltaTableSpec) -> str:
        """Generate CREATE TABLE DDL for a Delta Lake table."""
        col_defs = []
        for col in spec.columns:
            nullable = "" if col.nullable else " NOT NULL"
            comment = f" COMMENT '{col.comment}'" if col.comment else ""
            col_defs.append(f"    {col.name} {col.delta_type}{nullable}{comment}")

        cols_str = ",\n".join(col_defs)
        partition_str = ""
        if spec.partition_by:
            partition_str = f"\nPARTITIONED BY ({', '.join(spec.partition_by)})"

        properties = "\n".join(
            f"    '{k}' = '{v}'" for k, v in spec.table_properties.items()
        )
        props_str = f"\nTBLPROPERTIES (\n{properties}\n)" if properties else ""

        comment_str = f"\nCOMMENT '{spec.comment}'" if spec.comment else ""

        ddl = (
            f"CREATE TABLE IF NOT EXISTS {spec.catalog}.{spec.schema}.{spec.table_name} (\n"
            f"{cols_str}\n"
            f"){partition_str}{comment_str}{props_str};"
        )
        return ddl

    def generate_merge_statement(self, spec: DeltaTableSpec, source_view: str) -> str:
        """Generate MERGE INTO statement for incremental loads."""
        target = f"{spec.catalog}.{spec.schema}.{spec.table_name}"
        merge_condition = " AND ".join(
            f"target.{k} = source.{k}" for k in spec.merge_keys
        )
        update_cols = [
            f"target.{c.name} = source.{c.name}"
            for c in spec.columns
            if c.name not in spec.merge_keys
        ]
        insert_cols = ", ".join(c.name for c in spec.columns)
        insert_vals = ", ".join(f"source.{c.name}" for c in spec.columns)

        return f"""MERGE INTO {target} AS target
USING {source_view} AS source
ON {merge_condition}
WHEN MATCHED THEN UPDATE SET
    {',\n    '.join(update_cols)}
WHEN NOT MATCHED THEN INSERT ({insert_cols})
VALUES ({insert_vals});"""

    def generate_zordering_statement(self, spec: DeltaTableSpec) -> str:
        """Generate OPTIMIZE + ZORDER statement."""
        target = f"{spec.catalog}.{spec.schema}.{spec.table_name}"
        if spec.zordering_by:
            return f"OPTIMIZE {target}\nZORDER BY ({', '.join(spec.zordering_by)});"
        return f"OPTIMIZE {target};"

    def convert_table(self, table_meta: Dict) -> DeltaTableSpec:
        """Convert a table metadata dict (from BO schema catalogue) to DeltaTableSpec."""
        raw_columns = table_meta.get("columns", [])
        primary_keys = table_meta.get("primary_keys", [])
        table_name = table_meta.get("name", "unknown_table").lower()
        row_count = table_meta.get("estimated_rows", 0)

        columns = []
        for col in raw_columns:
            if isinstance(col, str):
                col = {"name": col, "type": "varchar"}
            delta_type = self.map_column_type(col.get("type", "varchar"))
            columns.append(ColumnDef(
                name=col["name"],
                source_type=col.get("type", "varchar"),
                delta_type=delta_type,
                nullable=col.get("nullable", True)
            ))

        partition_by = self.infer_partition_columns(
            [{"name": c.name, "type": c.source_type} for c in columns]
        )
        zordering = self.infer_zordering_columns(
            [{"name": c.name} for c in columns], primary_keys
        )

        # Determine load strategy
        if "fact" in table_name.lower():
            load_strategy = "INCREMENTAL_MERGE"
        elif "dim" in table_name.lower():
            load_strategy = "INCREMENTAL_MERGE"
        else:
            load_strategy = "FULL"

        # Mark partition/zordering columns
        for col in columns:
            col.is_partition_col = col.name in partition_by
            col.is_zordering_col = col.name in zordering

        return DeltaTableSpec(
            catalog=self.target_catalog,
            schema=self.silver_schema,
            table_name=table_name,
            columns=columns,
            partition_by=partition_by,
            zordering_by=zordering,
            table_properties={
                "delta.autoOptimize.optimizeWrite": "true",
                "delta.autoOptimize.autoCompact": "true",
                "delta.dataSkippingNumIndexedCols": "4"
            },
            merge_keys=primary_keys if primary_keys else ["id"],
            load_strategy=load_strategy,
            source_table=f"dbo.{table_meta.get('name', table_name)}",
            estimated_row_count=row_count,
            comment=f"Migrated from Business Objects warehouse: {table_meta.get('name', table_name)}"
        )

    def generate_migration_scripts(self, catalogue_path: str, output_dir: str):
        """
        Read a BO schema catalogue and generate all DDL/MERGE scripts.
        """
        with open(catalogue_path, "r") as f:
            catalogue = json.load(f)

        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        tables = catalogue.get("tables", [])
        all_specs = []
        for table_meta in tables:
            if not isinstance(table_meta, dict):
                continue
            spec = self.convert_table(table_meta)
            all_specs.append(spec)

            # Write DDL
            ddl_file = out / f"create_{spec.table_name}.sql"
            with open(ddl_file, "w") as f:
                f.write(f"-- DDL for {spec.table_name}\n")
                f.write(self.generate_delta_ddl(spec))
                f.write("\n\n")
                f.write(f"-- OPTIMIZE + ZORDER\n")
                f.write(self.generate_zordering_statement(spec))

            # Write MERGE
            merge_file = out / f"merge_{spec.table_name}.sql"
            source_view = f"bronze_staging.v_{spec.table_name}"
            with open(merge_file, "w") as f:
                f.write(f"-- MERGE INTO for {spec.table_name}\n")
                f.write(self.generate_merge_statement(spec, source_view))

        print(f"Generated {len(all_specs)} table DDL scripts in {out}")
        return all_specs


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Convert BO warehouse tables to Delta Lake")
    parser.add_argument("--config", required=True, help="Path to migration_config.yaml")
    parser.add_argument("--catalogue", help="Schema catalogue JSON from bo_schema_extractor")
    parser.add_argument("--output", default="delta_scripts", help="Output directory for DDL scripts")
    args = parser.parse_args()

    converter = DeltaLakeConverter(args.config)
    print(f"Delta Lake Converter initialised. Target catalog: {converter.target_catalog}")

    if args.catalogue:
        specs = converter.generate_migration_scripts(args.catalogue, args.output)
        print(f"Conversion complete. {len(specs)} tables processed.")
    else:
        print("No catalogue provided. Run bo_schema_extractor.py first.")


if __name__ == "__main__":
    main()
