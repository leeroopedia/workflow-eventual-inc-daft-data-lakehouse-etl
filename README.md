# Daft Data Lakehouse ETL Pipeline

> End-to-end Extract-Transform-Load pipeline using [Daft](https://github.com/Eventual-Inc/Daft) to process data across Apache Iceberg, Delta Lake, and Apache Hudi lakehouse table formats.

## Overview

### What is this?

A production-ready ETL pipeline that reads data from modern lakehouse table formats (Iceberg, Delta Lake, Hudi), transforms it using Daft's high-performance DataFrame API, validates data quality, and writes results back to lakehouse tables with ACID guarantees. All operations are lazily evaluated and optimized before execution.

### Why use this?

Building ETL pipelines over lakehouse formats typically requires gluing together multiple libraries, managing catalog connections, handling different write semantics, and implementing data quality checks from scratch. This workflow packages those concerns into a structured, configurable pipeline that works with any combination of supported source and target formats.

### When to use this?

Use this workflow when you need to:

- Build ETL pipelines that read from and write to Iceberg, Delta Lake, or Hudi tables
- Incrementally append or overwrite data in lakehouse tables with transactional guarantees
- Run periodic aggregations, joins, or denormalization jobs on lakehouse data
- Migrate data between formats (e.g., Parquet files to Iceberg tables)
- Perform cross-table joins and transformations within a lakehouse architecture

**Example use cases:**
- Daily aggregation of raw event data into curated analytical tables
- Enriching transaction records by joining with customer dimension tables
- Converting a collection of Parquet files into a managed Iceberg table
- Computing running totals and rankings with window functions across partitioned data

---

## Quick Start

### Prerequisites

- Python 3.10+
- `pip` package manager

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-eventual-inc-daft-data-lakehouse-etl.git
cd workflow-eventual-inc-daft-data-lakehouse-etl
pip install -r requirements.txt
```

For specific lakehouse format support, install the optional dependencies:

```bash
# Apache Iceberg support
pip install pyiceberg>=0.6.0

# Delta Lake support
pip install deltalake>=0.17.0

# Distributed execution with Ray
pip install "ray[default]>=2.10.0"
```

### Basic Usage

Run the self-contained example (no external catalog needed):

```bash
python scripts/run_example.py
```

Run with a custom configuration file:

```bash
python scripts/run_pipeline.py --config config/pipeline_config.yaml
```

---

## Project Structure

```
workflow-eventual-inc-daft-data-lakehouse-etl/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Pipeline configuration (sources, transforms, targets)
├── src/
│   ├── __init__.py
│   ├── extractors/                  # Data extraction from lakehouse formats
│   │   ├── __init__.py
│   │   ├── iceberg_extractor.py     # Apache Iceberg reader
│   │   ├── deltalake_extractor.py   # Delta Lake reader
│   │   └── hudi_extractor.py        # Apache Hudi reader
│   ├── transformers/                # Data transformation operations
│   │   ├── __init__.py
│   │   ├── column_transforms.py     # Column add/filter/cast/sort
│   │   ├── aggregations.py          # GroupBy and global aggregations
│   │   ├── join_transforms.py       # Multi-table joins
│   │   └── window_transforms.py     # Window functions (rank, running totals)
│   ├── validators/                  # Data quality validation
│   │   ├── __init__.py
│   │   └── quality_checks.py        # Row counts, null checks, statistics
│   └── loaders/                     # Data loading to target formats
│       ├── __init__.py
│       ├── iceberg_loader.py        # Apache Iceberg writer
│       ├── deltalake_loader.py      # Delta Lake writer
│       └── parquet_loader.py        # Parquet file writer
├── pipelines/
│   ├── __init__.py
│   └── lakehouse_etl.py             # Main pipeline orchestrator
├── scripts/
│   ├── run_pipeline.py              # Config-driven entry point
│   └── run_example.py               # Self-contained example with sample data
└── tests/
    ├── __init__.py
    └── test_pipeline.py             # Unit tests for pipeline components
```

**Why this structure?** The project follows a standard ETL organization pattern: extractors, transformers, validators, and loaders are separated into distinct modules matching their responsibility in the pipeline. This makes it straightforward to add new source/target formats or transformation logic without modifying existing components. The `pipelines/` directory contains the orchestrator that ties everything together, while `scripts/` provides user-facing entry points.

---

## Configuration

The pipeline is driven by a YAML configuration file. See `config/pipeline_config.yaml` for a complete example.

### Key Parameters

| Section | Parameter | Description | Default |
|---------|-----------|-------------|---------|
| `extraction.format` | Source table format | `iceberg`, `deltalake`, `hudi`, or `parquet` | - |
| `extraction.source` | Source path or table name | URI or fully qualified table identifier | - |
| `extraction.snapshot_id` | Iceberg snapshot ID | For time-travel queries | `null` |
| `extraction.version` | Delta Lake version | For time-travel queries | `null` |
| `load.format` | Target table format | `iceberg`, `deltalake`, or `parquet` | - |
| `load.destination` | Target path or table name | URI or fully qualified table identifier | - |
| `load.mode` | Write mode | `append`, `overwrite` | `append` |
| `load.compression` | Parquet compression codec | `snappy`, `gzip`, `zstd`, `lz4`, `none` | `snappy` |
| `load.partition_cols` | Hive-style partition columns | List of column names | `null` |
| `validation.min_rows` | Minimum expected row count | Fails if below this threshold | `1` |
| `validation.not_null_columns` | Non-nullable columns | List of column names | `[]` |
| `validation.preview_rows` | Rows to display during validation | Integer | `8` |

### Iceberg Catalog Configuration

```yaml
extraction:
  format: "iceberg"
  source: "my_namespace.my_table"
  catalog_name: "production"
  catalog_properties:
    uri: "http://localhost:8181"
    type: "rest"
    s3.endpoint: "http://localhost:9000"
    s3.access-key-id: "admin"
    s3.secret-access-key: "password"
```

### Delta Lake Configuration

```yaml
extraction:
  format: "deltalake"
  source: "s3://my-bucket/delta-table/"
  version: 5  # optional time-travel
```

---

## Detailed Usage

### Step-by-Step Guide

The pipeline executes six steps in order:

1. **Catalog Registration** - Connect to data catalogs (Iceberg REST, Glue, Hive) or resolve table URIs (Delta Lake, Hudi).

2. **Data Extraction** - Read source tables into lazy Daft DataFrames. Daft leverages table metadata for partition pruning and data skipping.

3. **Data Transformation** - Apply column operations, filters, joins, aggregations, and window functions. All operations compose into an optimized query plan.

4. **Data Quality Validation** - Verify row counts, null constraints, and statistical properties before writing.

5. **Data Loading** - Write results to the target lakehouse table with ACID guarantees (Iceberg, Delta Lake) or Parquet files.

6. **Post-Write Verification** - Re-read the target table and verify the data was persisted correctly.

### Programmatic Usage

You can build pipelines directly in Python without a YAML config:

```python
import daft
from daft import col
from pipelines.lakehouse_etl import (
    ExtractionConfig,
    LakehouseETLPipeline,
    LoadConfig,
    ValidationConfig,
)

pipeline = LakehouseETLPipeline(
    extraction=ExtractionConfig(
        format="deltalake",
        source="s3://my-bucket/raw-events/",
    ),
    load=LoadConfig(
        format="iceberg",
        destination="analytics.curated_events",
        catalog_name="production",
        catalog_properties={"uri": "http://localhost:8181", "type": "rest"},
        mode="append",
    ),
    validation=ValidationConfig(
        min_rows=1000,
        not_null_columns=["event_id", "timestamp"],
    ),
    transforms=[
        lambda df: df.where(col("event_type") != "test"),
        lambda df: df.with_column("revenue", col("price") * col("quantity")),
        lambda df: df.sort("timestamp"),
    ],
)

write_metadata = pipeline.run()
```

### Using Individual Components

Each pipeline component can be used independently:

```python
from src.extractors import DeltaLakeExtractor
from src.transformers import ColumnTransformer, AggregationTransformer
from src.validators import DataQualityValidator
from src.loaders import ParquetLoader

# Extract
extractor = DeltaLakeExtractor()
df = extractor.read("s3://bucket/my-table/")

# Transform
df = (
    ColumnTransformer(df)
    .filter(col("status") == "active")
    .add_column("total", col("price") * col("qty"))
    .sort_by("total", desc=True)
    .build()
)

# Validate
validator = DataQualityValidator(df)
validator.check_row_count(min_rows=100)
validator.check_no_nulls(["order_id"])

# Load
loader = ParquetLoader()
loader.write(df, "/output/results/", compression="zstd")
```

### Advanced Options

| Flag | Description |
|------|-------------|
| `--config PATH` | Path to YAML configuration file |
| `--log-level LEVEL` | Logging verbosity: DEBUG, INFO, WARNING, ERROR |
| `--output-dir PATH` | Output directory (run_example.py only) |

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

The project follows standard Python conventions with type hints on all function signatures and module/class/method docstrings.

---

## References

- [Daft Documentation](https://docs.daft.ai) - Full API reference
- [Daft GitHub Repository](https://github.com/Eventual-Inc/Daft) - Source code and issues
- [Iceberg Connector Guide](https://docs.daft.ai/en/stable/connectors/iceberg/) - Iceberg integration details
- [Delta Lake Connector Guide](https://docs.daft.ai/en/stable/connectors/delta_lake/) - Delta Lake integration details
- [Hudi Connector Guide](https://docs.daft.ai/en/stable/connectors/hudi/) - Hudi integration details

---

## License

This project is provided under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
