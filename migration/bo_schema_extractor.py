#!/usr/bin/env python3
"""
BO Schema Extractor
Extracts Business Objects universe schemas, report dependencies, and data flows.
Outputs a normalised schema catalogue for use in migration planning.
"""

import os
import json
import yaml
import xml.etree.ElementTree as ET
from dataclasses import dataclass, asdict, field
from typing import List, Dict, Optional
from pathlib import Path


@dataclass
class BOTable:
    """Represents a table or alias in a BO universe."""
    name: str
    schema: str
    alias: Optional[str] = None
    columns: List[str] = field(default_factory=list)
    primary_keys: List[str] = field(default_factory=list)


@dataclass
class BOJoin:
    """Represents a join between two tables in a BO universe."""
    left_table: str
    left_column: str
    right_table: str
    right_column: str
    join_type: str = "INNER"
    cardinality: str = "N-1"


@dataclass
class BOObject:
    """Represents a dimension, measure or detail object in a BO universe."""
    name: str
    object_type: str  # dimension, measure, detail
    sql_expression: str
    data_type: str
    qualification: Optional[str] = None


@dataclass
class BOUniverse:
    """Represents a full Business Objects universe schema."""
    name: str
    connection_name: str
    tables: List[BOTable] = field(default_factory=list)
    joins: List[BOJoin] = field(default_factory=list)
    objects: List[BOObject] = field(default_factory=list)


@dataclass
class BOReport:
    """Represents a BO Web Intelligence or Crystal report."""
    name: str
    universe: str
    query_filters: List[str] = field(default_factory=list)
    result_objects: List[str] = field(default_factory=list)
    data_providers: List[str] = field(default_factory=list)


class BOSchemaExtractor:
    """
    Extracts and catalogues Business Objects universe schemas.
    Supports UNV (universe) and REP (report) file parsing.
    """

    def __init__(self, config_path: str):
        with open(config_path, "r") as f:
            self.config = yaml.safe_load(f)
        self.output_dir = Path(self.config.get("output_dir", "schemas"))
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def extract_universe(self, universe_xml: str) -> BOUniverse:
        """
        Parse a BO universe XML export and extract schema metadata.
        In production, this parses exported .unv or .unx files.
        """
        # Simulated extraction from XML structure
        root = ET.fromstring(universe_xml)

        universe_name = root.findtext("Name", default="UnknownUniverse")
        connection = root.findtext("Connection/Name", default="default_connection")

        tables = []
        for table_el in root.findall(".//Table"):
            table = BOTable(
                name=table_el.get("name", ""),
                schema=table_el.get("schema", "dbo"),
                alias=table_el.get("alias"),
                columns=[col.get("name", "") for col in table_el.findall("Column")],
                primary_keys=[col.get("name", "") for col in table_el.findall("Column[@pk='true']")]
            )
            tables.append(table)

        joins = []
        for join_el in root.findall(".//Join"):
            join = BOJoin(
                left_table=join_el.get("left_table", ""),
                left_column=join_el.get("left_col", ""),
                right_table=join_el.get("right_table", ""),
                right_column=join_el.get("right_col", ""),
                join_type=join_el.get("type", "INNER"),
                cardinality=join_el.get("cardinality", "N-1")
            )
            joins.append(join)

        objects = []
        for obj_el in root.findall(".//Object"):
            obj = BOObject(
                name=obj_el.get("name", ""),
                object_type=obj_el.get("type", "dimension"),
                sql_expression=obj_el.findtext("SQL", default=""),
                data_type=obj_el.get("data_type", "String")
            )
            objects.append(obj)

        return BOUniverse(
            name=universe_name,
            connection_name=connection,
            tables=tables,
            joins=joins,
            objects=objects
        )

    def extract_report_metadata(self, report_xml: str) -> BOReport:
        """
        Parse a BO report definition and extract query metadata.
        """
        root = ET.fromstring(report_xml)

        report = BOReport(
            name=root.findtext("Name", default="UnknownReport"),
            universe=root.findtext("DataProvider/Universe", default=""),
            query_filters=[f.text for f in root.findall(".//Filter") if f.text],
            result_objects=[o.text for o in root.findall(".//ResultObject") if o.text],
            data_providers=[dp.get("name", "") for dp in root.findall(".//DataProvider")]
        )
        return report

    def catalogue_universe(self, universe: BOUniverse) -> Dict:
        """Convert a BOUniverse to a migration catalogue entry."""
        catalogue = {
            "universe_name": universe.name,
            "connection": universe.connection_name,
            "table_count": len(universe.tables),
            "join_count": len(universe.joins),
            "object_count": len(universe.objects),
            "tables": [asdict(t) for t in universe.tables],
            "joins": [asdict(j) for j in universe.joins],
            "objects": [asdict(o) for o in universe.objects],
            "migration_complexity": self._assess_complexity(universe)
        }
        return catalogue

    def _assess_complexity(self, universe: BOUniverse) -> str:
        """Estimate migration complexity based on universe characteristics."""
        score = len(universe.tables) + len(universe.joins) * 2 + len(universe.objects)
        if score < 50:
            return "LOW"
        elif score < 150:
            return "MEDIUM"
        else:
            return "HIGH"

    def save_catalogue(self, catalogue: Dict, filename: str):
        """Save schema catalogue to JSON output."""
        output_path = self.output_dir / filename
        with open(output_path, "w") as f:
            json.dump(catalogue, f, indent=2)
        print(f"Catalogue saved: {output_path}")
        return str(output_path)

    def generate_migration_report(self, catalogues: List[Dict]) -> Dict:
        """Generate a summary migration assessment from all catalogues."""
        total_tables = sum(c["table_count"] for c in catalogues)
        total_joins = sum(c["join_count"] for c in catalogues)
        total_objects = sum(c["object_count"] for c in catalogues)
        high_complexity = [c["universe_name"] for c in catalogues if c["migration_complexity"] == "HIGH"]

        return {
            "total_universes": len(catalogues),
            "total_tables": total_tables,
            "total_joins": total_joins,
            "total_objects": total_objects,
            "high_complexity_universes": high_complexity,
            "estimated_migration_weeks": max(1, total_tables // 20 + len(high_complexity) * 2)
        }


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Extract Business Objects universe schemas")
    parser.add_argument("--config", required=True, help="Path to migration_config.yaml")
    parser.add_argument("--universe-dir", help="Directory containing universe XML exports")
    args = parser.parse_args()

    extractor = BOSchemaExtractor(args.config)
    print(f"BO Schema Extractor initialised. Output dir: {extractor.output_dir}")

    # In production: iterate over .unv/.unx files in universe_dir
    # For POC demo: generate a sample catalogue
    sample_catalogue = {
        "universe_name": "Sales_Reporting_Universe",
        "connection": "SQL_Server_Prod",
        "table_count": 18,
        "join_count": 22,
        "object_count": 95,
        "migration_complexity": "MEDIUM",
        "tables": [
            {"name": "FACT_SALES", "schema": "dbo", "columns": ["sale_id", "product_id", "customer_id", "sale_date", "amount"], "primary_keys": ["sale_id"]},
            {"name": "DIM_PRODUCT", "schema": "dbo", "columns": ["product_id", "product_name", "category", "subcategory"], "primary_keys": ["product_id"]},
            {"name": "DIM_CUSTOMER", "schema": "dbo", "columns": ["customer_id", "customer_name", "region", "segment"], "primary_keys": ["customer_id"]}
        ]
    }
    extractor.save_catalogue(sample_catalogue, "sales_reporting_universe.json")
    print("Schema extraction complete.")


if __name__ == "__main__":
    main()
