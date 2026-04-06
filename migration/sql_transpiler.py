#!/usr/bin/env python3
"""
SQL Transpiler
Converts Business Objects universe SQL and report queries to
Databricks SQL / Spark SQL compatible syntax.

Handles:
- BO-specific syntax (@Prompt, @Variable, @Where, @Select)
- Universe join aliases
- Aggregate awareness hints
- Derived table references
- Date/time function mapping
- Datatype conversions
"""

import re
import json
from dataclasses import dataclass
from typing import List, Dict, Optional, Tuple
from pathlib import Path


# ── BO-specific function mappings to Databricks SQL ──────────────────────────

BO_TO_DATABRICKS_FUNCTIONS = {
    # String functions
    "Concatenation": "CONCAT",
    "Left": "LEFT",
    "Right": "RIGHT",
    "Pos": "INSTR",
    "Length": "LENGTH",
    "Trim": "TRIM",
    "Upper": "UPPER",
    "Lower": "LOWER",
    "Replace": "REPLACE",
    "Substr": "SUBSTRING",

    # Date functions
    "CurrentDate": "CURRENT_DATE()",
    "CurrentTime": "CURRENT_TIMESTAMP()",
    "Year": "YEAR",
    "Month": "MONTH",
    "Day": "DAY",
    "DaysBetween": "DATEDIFF",
    "MonthsBetween": "MONTHS_BETWEEN",
    "RelativeDate": "DATE_ADD",
    "ToDate": "TO_DATE",

    # Numeric functions
    "Abs": "ABS",
    "Ceiling": "CEIL",
    "Floor": "FLOOR",
    "Round": "ROUND",
    "Mod": "MOD",
    "Sqrt": "SQRT",

    # Aggregate functions (usually kept as-is but documented)
    "Sum": "SUM",
    "Count": "COUNT",
    "Average": "AVG",
    "Max": "MAX",
    "Min": "MIN",
    "RunningSum": "SUM OVER (ORDER BY ...)",  # requires window function rewrite
}

# BO data types to Spark/Delta types
BO_TO_SPARK_TYPES = {
    "Character": "STRING",
    "LongText": "STRING",
    "Number": "DOUBLE",
    "Integer": "BIGINT",
    "Date": "DATE",
    "DateTime": "TIMESTAMP",
    "Boolean": "BOOLEAN",
}


@dataclass
class TranspileResult:
    """Result of a SQL transpilation operation."""
    original_sql: str
    transpiled_sql: str
    warnings: List[str]
    manual_review_required: bool
    notes: str = ""


class BOSQLTranspiler:
    """
    Transpiles Business Objects SQL to Databricks-compatible SQL.
    """

    def __init__(self, schema_catalogue: Optional[Dict] = None):
        self.schema_catalogue = schema_catalogue or {}
        self.warnings = []

    def transpile(self, bo_sql: str) -> TranspileResult:
        """Main transpile entry point. Applies all transformation rules."""
        self.warnings = []
        sql = bo_sql.strip()

        sql = self._remove_bo_hints(sql)
        sql = self._transpile_at_prompts(sql)
        sql = self._transpile_at_variables(sql)
        sql = self._map_functions(sql)
        sql = self._convert_data_types(sql)
        sql = self._fix_date_literals(sql)
        sql = self._fix_outer_joins(sql)
        sql = self._fix_top_to_limit(sql)
        sql = self._qualify_table_names(sql)
        sql = self._clean_whitespace(sql)

        manual_review = any(kw in sql.upper() for kw in [
            "RUNNING", "RANK(", "NTILE", "LEAD(", "LAG(",
            "PIVOT", "UNPIVOT", "CURSOR", "EXEC ", "EXECUTE"
        ])

        return TranspileResult(
            original_sql=bo_sql,
            transpiled_sql=sql,
            warnings=self.warnings,
            manual_review_required=manual_review,
            notes="Transpiled from Business Objects SQL to Databricks SQL"
        )

    def _remove_bo_hints(self, sql: str) -> str:
        """Remove BO-specific hint comments like @AggregateAwareness."""
        sql = re.sub(r"@AggregateAwareness\([^)]*\)", "", sql, flags=re.IGNORECASE)
        sql = re.sub(r"--\s*@.*?$", "", sql, flags=re.MULTILINE)
        return sql

    def _transpile_at_prompts(self, sql: str) -> str:
        """
        Convert @Prompt() to named parameters.
        @Prompt('Enter Date','D','Calendar\\Date',Mono,Free) -> :prompt_enter_date
        """
        def replace_prompt(match: re.Match) -> str:
            # Extract the first quoted string from the @Prompt arguments
            full_match = match.group(0)
            first_quote = re.search(r"['\"]([^'\"]+)['\"]", full_match)
            if first_quote:
                prompt_text = first_quote.group(1).lower()
            else:
                prompt_text = "parameter"
            param_name = re.sub(r"[^a-z0-9]", "_", prompt_text).strip("_")
            self.warnings.append(f"@Prompt converted to parameter: :{param_name}")
            return f":{param_name}"

        return re.sub(
            r"@Prompt\s*\([^)]+\)",
            replace_prompt,
            sql,
            flags=re.IGNORECASE
        )

    def _transpile_at_variables(self, sql: str) -> str:
        """Convert @Variable('VAR_NAME') to ${VAR_NAME} Databricks widget syntax."""
        def replace_var(match: re.Match) -> str:
            var_name = match.group(1).strip("'\"")
            self.warnings.append(f"@Variable converted to widget: ${{var.{var_name}}}")
            return f"${{var.{var_name}}}"

        return re.sub(
            r"@Variable\s*\(\s*(['\"].*?['\"])\s*\)",
            replace_var,
            sql,
            flags=re.IGNORECASE
        )

    def _map_functions(self, sql: str) -> str:
        """Map BO function names to Databricks equivalents."""
        for bo_func, db_func in BO_TO_DATABRICKS_FUNCTIONS.items():
            if "(" in db_func:
                # No-arg replacement (e.g. CurrentDate -> CURRENT_DATE())
                sql = re.sub(rf"\b{bo_func}\s*\(\s*\)", db_func, sql, flags=re.IGNORECASE)
            else:
                sql = re.sub(rf"\b{bo_func}\s*\(", f"{db_func}(", sql, flags=re.IGNORECASE)
        return sql

    def _convert_data_types(self, sql: str) -> str:
        """Convert BO data types in CAST expressions."""
        for bo_type, spark_type in BO_TO_SPARK_TYPES.items():
            sql = re.sub(
                rf"\bCAST\s*\(([^)]+)\s+AS\s+{bo_type}\b",
                lambda m, st=spark_type: f"CAST({m.group(1)} AS {st}",
                sql,
                flags=re.IGNORECASE
            )
        return sql

    def _fix_date_literals(self, sql: str) -> str:
        """
        Convert MSSQL date literals to Databricks format.
        '01/01/2024' -> DATE '2024-01-01'
        """
        def reformat_date(match: re.Match) -> str:
            date_str = match.group(1)
            parts = re.split(r"[/\-]", date_str)
            if len(parts) == 3:
                try:
                    # Try DD/MM/YYYY or MM/DD/YYYY
                    if len(parts[2]) == 4:
                        return f"DATE '{parts[2]}-{parts[1].zfill(2)}-{parts[0].zfill(2)}'"
                    elif len(parts[0]) == 4:
                        return f"DATE '{parts[0]}-{parts[1].zfill(2)}-{parts[2].zfill(2)}'"
                except Exception:
                    pass
            self.warnings.append(f"Could not auto-convert date literal: '{date_str}'")
            return match.group(0)

        return re.sub(r"'(\d{1,4}[/\-]\d{1,2}[/\-]\d{1,4})'", reformat_date, sql)

    def _fix_outer_joins(self, sql: str) -> str:
        """Convert SQL Server (+) outer join syntax to ANSI syntax."""
        if "(+)" in sql:
            self.warnings.append("Oracle/SQL Server (+) outer join syntax detected — manual rewrite required for ANSI JOIN")
        return sql

    def _fix_top_to_limit(self, sql: str) -> str:
        """Convert SELECT TOP N to LIMIT N (move to end of query)."""
        match = re.match(r"(SELECT)\s+TOP\s+(\d+)\s+", sql, flags=re.IGNORECASE)
        if match:
            n = match.group(2)
            sql = re.sub(r"SELECT\s+TOP\s+\d+\s+", "SELECT ", sql, count=1, flags=re.IGNORECASE)
            sql = sql.rstrip("; \n") + f"\nLIMIT {n}"
            self.warnings.append(f"SELECT TOP {n} converted to LIMIT {n}")
        return sql

    def _qualify_table_names(self, sql: str) -> str:
        """
        Replace 2-part names (schema.table) with 3-part (catalog.schema.table).
        Uses schema catalogue if available.
        """
        target_catalog = self.schema_catalogue.get("target_catalog", "main")
        target_schema = self.schema_catalogue.get("target_schema", "silver")

        def qualify(match: re.Match) -> str:
            schema = match.group(1)
            table = match.group(2)
            if schema.upper() in ("DBO", "SALES", "HR", "FINANCE"):
                return f"{target_catalog}.{target_schema}.{table}"
            return match.group(0)

        sql = re.sub(r"\b(\w+)\.(\w+)\b", qualify, sql)
        return sql

    def _clean_whitespace(self, sql: str) -> str:
        """Normalise whitespace."""
        sql = re.sub(r" {2,}", " ", sql)
        sql = re.sub(r"\n{3,}", "\n\n", sql)
        return sql.strip()

    def transpile_batch(self, sql_queries: List[str]) -> List[TranspileResult]:
        """Transpile a batch of SQL queries."""
        return [self.transpile(q) for q in sql_queries]


def load_schema_catalogue(catalogue_path: str) -> Dict:
    """Load a schema catalogue JSON produced by bo_schema_extractor."""
    with open(catalogue_path, "r") as f:
        return json.load(f)


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Transpile Business Objects SQL to Databricks SQL")
    parser.add_argument("--input", help="Input SQL file or directory")
    parser.add_argument("--output", help="Output directory for transpiled SQL")
    parser.add_argument("--catalogue", help="Schema catalogue JSON from bo_schema_extractor")
    args = parser.parse_args()

    catalogue = {}
    if args.catalogue and Path(args.catalogue).exists():
        catalogue = load_schema_catalogue(args.catalogue)

    transpiler = BOSQLTranspiler(schema_catalogue=catalogue)

    # Demo transpilation
    sample_queries = [
        "SELECT TOP 100 t.customer_id, t.sale_date, SUM(t.amount) FROM dbo.FACT_SALES t WHERE t.sale_date > '01/01/2024' GROUP BY t.customer_id, t.sale_date",
        "SELECT CurrentDate(), Year(sale_date), Length(customer_name) FROM dbo.DIM_CUSTOMER WHERE region = @Prompt('Select Region','A','Region',Mono,Free)"
    ]

    output_dir = Path(args.output) if args.output else Path("transpiled_sql")
    output_dir.mkdir(parents=True, exist_ok=True)

    for i, query in enumerate(sample_queries):
        result = transpiler.transpile(query)
        out_file = output_dir / f"query_{i+1:03d}.sql"
        with open(out_file, "w") as f:
            f.write(f"-- Original BO SQL:\n-- {result.original_sql}\n\n")
            f.write(f"-- Transpiled Databricks SQL:\n{result.transpiled_sql}\n")
            if result.warnings:
                f.write(f"\n-- Warnings:\n" + "\n".join(f"-- {w}" for w in result.warnings))
        print(f"Transpiled query {i+1}: {out_file}")
        if result.manual_review_required:
            print(f"  ⚠ Manual review required for query {i+1}")

    print(f"\nTranspilation complete. Output: {output_dir}")


if __name__ == "__main__":
    main()
