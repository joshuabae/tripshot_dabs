# Data Consolidation Pipeline Template

A Databricks Asset Bundle template for consolidating data from multiple sources/regions into unified streaming tables using [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/where-is-dlt) (formerly Delta Live Tables).

## Overview

### What This Template Does

This bundle creates a data consolidation pipeline that:
1. Reads from multiple source tables
2. Creates streaming tables for each configured table
3. Uses append flows to merge data from multiple regions into unified tables
4. Tags each record with its source region and ingestion timestamp

### Databricks Components Used

| Component | Purpose |
|-----------|---------|
| **Databricks Asset Bundles (DAB)** | Infrastructure-as-code for deploying and managing Databricks resources |
| **Lakeflow Spark Declarative Pipelines** | Defines streaming tables and data transformations using `pyspark.pipelines` |
| **Unity Catalog** | Manages data governance with catalog/schema isolation per environment |
| **Databricks Jobs** | Orchestrates pipeline execution on a schedule or on-demand |
| **Serverless Compute** | Runs pipelines without managing cluster infrastructure |

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Databricks Asset Bundle                      │
│                                                                 │
│  databricks.yml ──► Defines targets (dev, prod)                 │
│  resources/*.yml ──► Defines pipeline & job configurations      │
│  src/*.py ──► Pipeline code (pyspark.pipelines)                 │
│  configs/*.json ──► Runtime configuration                       │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Lakeflow Declarative Pipeline                  │
│                                                                 │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐       │
│  │ Region 1    │     │ Region 2    │     │ Region 3    │       │
│  │ Append Flow │     │ Append Flow │     │ Append Flow │       │
│  └──────┬──────┘     └──────┬──────┘     └──────┬──────┘       │
│         │                   │                   │               │
│         └───────────────────┼───────────────────┘               │
│                             ▼                                   │
│                   ┌─────────────────┐                           │
│                   │ Streaming Table │                           │
│                   └─────────────────┘                           │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                       Unity Catalog                             │
│                                                                 │
│  Dev:  <catalog>.dev.<table_name>                               │
│  Prod: <catalog>.prod.<table_name>                              │
└─────────────────────────────────────────────────────────────────┘
```

## Project Structure

```
dab_consolidation_template/
├── databricks.yml              # Bundle configuration (targets, variables)
├── README.md                   # This file
├── configs/
│   └── Default_Tables_Map.json # Runtime configuration (regions, tables, sources)
├── resources/
│   ├── jobs.yml                # Job definition
│   └── pipeline.yml            # Pipeline definition
└── src/
    └── consolidation_pipeline.py  # Pipeline code
```

## Quick Start

### 1. Configure Your Environment

Edit `databricks.yml` and replace the placeholder values:

```yaml
targets:
  dev:
    workspace:
      host: https://<your-dev-workspace>.cloud.databricks.com/  # ← Replace
    variables:
      catalog: <your-catalog>  # ← Replace
      schema: dev

  prod:
    workspace:
      host: https://<your-prod-workspace>.cloud.databricks.com/  # ← Replace
    variables:
      catalog: <your-catalog>  # ← Replace
      schema: prod
    permissions:
      - user_name: <your-email>@example.com  # ← Replace
        level: CAN_MANAGE
```

### 2. Configure CLI Authentication

```bash
# Configure dev workspace (will be default)
databricks configure --host https://<your-dev-workspace>.cloud.databricks.com

# Configure prod workspace with a named profile (if using separate workspace)
databricks configure --profile prod --host https://<your-prod-workspace>.cloud.databricks.com
```

### 3. Customize Your Data Sources

Edit `configs/Default_Tables_Map.json` to define your source tables:

```json
{
  "regions": ["US", "EU", "APAC"],
  "tables": [
    {
      "name": "your_table_name",
      "source": "your_catalog.your_schema.your_source_table"
    }
  ]
}
```

### 4. Deploy and Run

```bash
# Validate the bundle
databricks bundle validate

# Deploy to dev
databricks bundle deploy -t dev

# Run the job
databricks bundle run consolidation_job -t dev
```

## Deployment Commands

### Deploy to Dev (Default)

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run consolidation_job -t dev
```

### Deploy to Prod

```bash
# If using same workspace
databricks bundle deploy -t prod

# If using separate prod workspace with profile
databricks bundle deploy -t prod --profile prod
databricks bundle run consolidation_job -t prod --profile prod
```

### Destroy Deployment

```bash
# Destroy dev deployment
databricks bundle destroy -t dev --auto-approve

# Destroy prod deployment
databricks bundle destroy -t prod --auto-approve
```

## Configuration Reference

### databricks.yml Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `project_name` | Used in resource naming | `my_project` |
| `catalog` | Unity Catalog name | `main` |
| `schema` | Target schema for tables | `dev`, `prod` |

### Default_Tables_Map.json

| Field | Description |
|-------|-------------|
| `regions` | List of region identifiers for append flows |
| `tables[].name` | Name of the streaming table to create |
| `tables[].source` | Fully qualified source table name |

## Customization

### Adding More Tables

Add entries to `configs/Default_Tables_Map.json`:

```json
{
  "regions": ["US", "EU", "APAC"],
  "tables": [
    { "name": "table_1", "source": "catalog.schema.source_1" },
    { "name": "table_2", "source": "catalog.schema.source_2" }
  ]
}
```

### Adding More Regions

Update the `regions` array:

```json
{
  "regions": ["US", "EU", "APAC", "LATAM", "MEA"],
  "tables": [...]
}
```

### Modifying the Pipeline Logic

Edit `src/consolidation_pipeline.py` to customize:
- Column transformations
- Filtering logic
- Additional metadata columns

## Requirements

- Databricks CLI v0.200+
- Access to Unity Catalog
- Permissions to create pipelines and jobs in target workspace
