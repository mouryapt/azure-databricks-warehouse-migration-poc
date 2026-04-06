# Azure Databricks Warehouse Migration POC

A proof-of-concept demonstrating end-to-end migration from a legacy **Business Objects (BO)** data warehouse to a modern **Azure + Databricks** cloud data platform.

## What This POC Demonstrates

- **Discovery phase**: Extracting and cataloguing BO universe schemas, report dependencies, and data flows
- **SQL transpilation**: Converting legacy BO SQL and universe joins to Databricks-compatible SQL
- **Delta Lake conversion**: Re-platforming legacy warehouse tables to Delta Lake format with optimised partitioning
- **ADF orchestration**: Azure Data Factory pipeline definitions for incremental data ingestion
- **PySpark transformations**: Production-grade Databricks transformation jobs replacing BODI/BO Data Services ETL
- **Data quality**: Automated validation checks ensuring migration accuracy

## Architecture

```
Legacy Environment                     Modern Cloud Platform
─────────────────                     ─────────────────────
Business Objects Universe  ──────►    Azure Data Lake Gen2 (raw)
SQL Server DWH Tables      ──────►    Azure Data Factory (orchestration)
BO Reports / Universes     ──────►    Databricks Delta Lake (silver/gold)
BODI ETL Jobs              ──────►    PySpark Transformation Jobs
Crystal Reports            ──────►    Power BI / Azure SQL (reporting)
```

## Repository Structure

```
azure-databricks-warehouse-migration-poc/
├── migration/
│   ├── bo_schema_extractor.py         # Extract BO universe/report schemas
│   ├── delta_lake_converter.py        # Convert BO data to Delta Lake format
│   └── sql_transpiler.py             # Transpile BO SQL to Databricks SQL
├── pipelines/
│   ├── azure_data_factory_config.json # ADF pipeline definitions
│   └── databricks_transformation.py  # PySpark transformation jobs
├── config/
│   └── migration_config.yaml         # Environment and migration configuration
├── tests/
│   └── test_migration.py             # Unit tests for migration components
├── requirements.txt
└── .gitignore
```

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Source warehouse | SQL Server / Business Objects |
| Orchestration | Azure Data Factory |
| Storage | Azure Data Lake Storage Gen2 |
| Compute | Azure Databricks |
| Table format | Delta Lake |
| Transformations | PySpark, SQL |
| Configuration | YAML |
| Testing | pytest |

## Key Features

1. **BO Schema Extractor** — parses BO universe XML exports, maps joins, dimensions, and measures to a normalised schema catalogue
2. **SQL Transpiler** — converts BO-specific SQL syntax (universe aliases, aggregate awareness, derived tables) to ANSI SQL compatible with Databricks SQL warehouses
3. **Delta Lake Converter** — migrates legacy flat/star schema tables to Delta format with Z-ordering and partitioning optimised for query patterns
4. **ADF Pipeline Config** — parameterised pipeline templates for incremental merge loading from SQL Server to ADLS Gen2
5. **PySpark Transformations** — medallion architecture (Bronze → Silver → Gold) transformation jobs replacing legacy BODI ETL

## Running the POC

```bash
# Install dependencies
pip install -r requirements.txt

# Configure migration environment
cp config/migration_config.yaml config/migration_config.local.yaml
# Edit migration_config.local.yaml with your connection strings

# Extract BO schemas
python migration/bo_schema_extractor.py --config config/migration_config.yaml

# Transpile BO SQL
python migration/sql_transpiler.py --input schemas/ --output transpiled_sql/

# Convert to Delta Lake (run in Databricks or local mode)
python migration/delta_lake_converter.py --config config/migration_config.yaml

# Run tests
pytest tests/ -v
```

## Author

Mourya Padmanabhuni — [GitHub](https://github.com/mouryapt) | [LinkedIn](https://www.linkedin.com/in/mourya-padmanabhuni/)
