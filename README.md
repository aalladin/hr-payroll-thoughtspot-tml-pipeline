# Databricks HR Payroll → ThoughtSpot TML Pipeline

Publish a **Databricks Unity Catalog Metric View** as a searchable ThoughtSpot Worksheet via TML REST API. This pipeline creates an HR Payroll star schema in Databricks, generates ThoughtSpot TML artifacts, and imports them into your ThoughtSpot cluster — giving you a fully searchable, Spotter-enabled Worksheet in minutes.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Databricks Unity Catalog                      │
│                                                                   │
│  ┌───────────┐  ┌───────────┐  ┌───────────┐  ┌─────────────┐  │
│  │FACT_PAYROLL│  │DIM_EMPLOYEE│  │DIM_DEPT   │  │DIM_JOB_TITLE│  │
│  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘  └──────┬──────┘  │
│        │               │               │               │          │
│        └───────────────┴───────────────┴───────────────┘          │
│                              │                                    │
│                    ┌─────────▼─────────┐                         │
│                    │    PAYROLL_MV      │  UC Metric View         │
│                    │  (18 dims, 12 meas)│                         │
│                    └─────────┬─────────┘                         │
└──────────────────────────────┼───────────────────────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │   TML Generation     │
                    │  7 table + 1 model   │
                    └──────────┬──────────┘
                               │
┌──────────────────────────────┼───────────────────────────────────┐
│                    ThoughtSpot                                     │
│                    ┌─────────▼─────────┐                         │
│                    │  PAYROLL_MODEL     │  Worksheet              │
│                    │  (Spotter-enabled) │                         │
│                    └───────────────────┘                         │
└──────────────────────────────────────────────────────────────────┘
```

---

## Prerequisites

Before starting, ensure you have:

- A **Databricks workspace** with Unity Catalog enabled
- A **ThoughtSpot** instance (Cloud or Software, version 9.0+)
- A **Databricks connection** already configured in ThoughtSpot (type: Databricks, auth: OAuth or PAT)
- Admin access to create Databricks secret scopes
- ThoughtSpot admin access to generate API tokens

---

## Directory Structure

```
hr-payroll-thoughtspot-pipeline/
├── README.md
├── .gitignore
├── sql/
│   ├── 01_create_tables.sql       # Creates star schema tables
│   ├── 02_create_metric_view.sql  # Creates UC Metric View (18 dims, 12 measures)
│   └── 03_create_flat_view.sql    # Alternative: pre-joined flat view
├── tml/
│   ├── tables/                    # ThoughtSpot table TMLs (one per table)
│   │   ├── FACT_PAYROLL.table.tml
│   │   ├── DIM_EMPLOYEE.table.tml
│   │   ├── DIM_DEPARTMENT.table.tml
│   │   ├── DIM_JOB_TITLE.table.tml
│   │   ├── DIM_LOCATION.table.tml
│   │   ├── DIM_PAY_PERIOD.table.tml
│   │   └── DIM_DATE.table.tml
│   ├── models/                    # ThoughtSpot model TML (Worksheet definition)
│   │   └── PAYROLL_MODEL.model.tml
│   └── PAYROLL_SV.table.tml       # Alternative: flat view TML
├── notebooks/
│   └── tml_export_to_thoughtspot.py   # Main pipeline notebook
└── scripts/
    └── token_refresh.py               # Scheduled token refresh (optional)
```

---

## Setup Guide (Step by Step)

### Step 1: Configure Your Environment

Open `notebooks/tml_export_to_thoughtspot.py` and update the `CONFIG` block at the top:

```python
CONFIG = {
    "ts_base_url": "https://<YOUR-CLUSTER>.thoughtspot.cloud",  # Your ThoughtSpot URL
    "secret_scope": "thoughtspot",                               # Databricks secret scope name
    "secret_key": "api-token",                                   # Secret key for the API token
    "connection_name": "<YOUR-CONNECTION-NAME>",                  # Exact name of your Databricks connection in ThoughtSpot
    "tml_dir": "<path-to-tml-folder>"                            # Workspace path to the tml/ directory
}
```

**Values to replace:**

| Placeholder | Description | Example |
|-------------|-------------|---------|
| `<YOUR-CLUSTER>` | Your ThoughtSpot instance hostname | `mycompany.thoughtspot.cloud` |
| `<YOUR-CONNECTION-NAME>` | The name of the Databricks connection as it appears in ThoughtSpot | `Databricks Prod` |
| `<path-to-tml-folder>` | Absolute workspace path to the `tml/` directory after importing to Databricks | `/Workspace/Users/you@company.com/hr-payroll-thoughtspot-pipeline/tml` |

---

### Step 2: Create the Databricks Schema and Tables

Run the SQL scripts in order against your Databricks SQL warehouse or cluster:

```sql
-- 1. Update the catalog and schema names in 01_create_tables.sql to match YOUR environment
--    Default: catalog = ts_agent_demo, schema = hr_payroll
--    Change these to your own catalog/schema if needed.

USE CATALOG <your_catalog>;
CREATE SCHEMA IF NOT EXISTS <your_schema>;
USE SCHEMA <your_schema>;

-- 2. Then run the full 01_create_tables.sql script to create the star schema
-- 3. Run 02_create_metric_view.sql to create the UC Metric View
```

> **Note:** If you change the catalog or schema name, you must also update the `db` and `schema` fields in each TML file under `tml/tables/`.

---

### Step 3: Update the TML Files

The TML files reference a connection name and catalog/schema. Update these in **every** `.tml` file under `tml/tables/` and `tml/models/`:

```yaml
# In each table TML, update these fields:
table:
  name: FACT_PAYROLL
  db: <your_catalog>          # ← Your Databricks catalog (lowercase)
  schema: <your_schema>       # ← Your schema (lowercase)
  db_table: fact_payroll
  connection:
    name: <YOUR-CONNECTION-NAME>   # ← Must match EXACTLY what's in ThoughtSpot
```

**Important rules for TML values:**
- `db`, `schema`, `db_table`, and `db_column_name` must be **lowercase** (Unity Catalog convention)
- `connection.name` must match the **exact** connection name in ThoughtSpot (case-sensitive)

---

### Step 4: Create a ThoughtSpot API Token

Generate an API token from your ThoughtSpot cluster:

```bash
curl -X POST \
  --url 'https://<YOUR-CLUSTER>.thoughtspot.cloud/api/rest/2.0/auth/token/full' \
  -H 'Accept: application/json' \
  -H 'Content-Type: application/json' \
  --data-raw '{
    "username": "<your-thoughtspot-username>",
    "password": "<your-password>",
    "validity_time_in_sec": 86400
  }'
```

Copy the `token` value from the response.

---

### Step 5: Store the Token in Databricks Secrets

Run this in a Databricks notebook (one-time setup):

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

# Create the scope (skip if it already exists)
w.secrets.create_scope(scope="thoughtspot")

# Store the API token
w.secrets.put_secret(
    scope="thoughtspot",
    key="api-token",
    string_value="<paste-your-token-here>"
)
```

---

### Step 6: Verify the ThoughtSpot Connection

In ThoughtSpot, verify your Databricks connection:

1. Go to **Data → Connections**
2. Find your connection (e.g., `Databricks Prod`)
3. Ensure it has:
   - Correct Databricks server hostname and HTTP path
   - The catalog you used in Step 2 listed as an available database
   - Valid authentication (OAuth or PAT)
4. Click **Test Connection** to confirm

---

### Step 7: Run the Pipeline

1. Import the `notebooks/tml_export_to_thoughtspot.py` file into your Databricks workspace
2. Attach to a cluster or SQL warehouse
3. Run all cells in sequence

The notebook will:
- Authenticate to your ThoughtSpot cluster
- Import all 7 table TMLs (dimensions first, then fact)
- Import the PAYROLL_MODEL model TML (creates the Worksheet)
- Validate with test search queries

---

### Step 8: Validate in ThoughtSpot

Open ThoughtSpot and try these searches against the `PAYROLL_MODEL` Worksheet:

- `[Net Pay] by [Department Name]`
- `[Gross Pay] [Headcount] by [Region]`
- `[Overtime Hours] by [Job Level]`

If all queries return data, the pipeline is complete.

---

## Optional: Automated Token Refresh

API tokens expire. To avoid manual renewal, schedule `scripts/token_refresh.py` as a Databricks Job:

1. Store username/password in secrets:
   ```python
   w.secrets.put_secret(scope="thoughtspot", key="username", string_value="<your-user>")
   w.secrets.put_secret(scope="thoughtspot", key="password", string_value="<your-pass>")
   ```

2. Update `TS_BASE_URL` in `scripts/token_refresh.py` to your cluster URL

3. Schedule as a Databricks Job running every 12 hours:
   ```
   Cron: 0 0 */12 * * ? *
   ```

---

## Customization Guide

### Using Your Own Data

This pipeline uses a sample HR Payroll schema. To adapt it for your own tables:

1. Replace the SQL in `sql/01_create_tables.sql` with your own table definitions
2. Update `tml/tables/*.tml` to match your table and column names
3. Update `tml/models/PAYROLL_MODEL.model.tml` with your joins, formulas, and column definitions
4. Adjust the `import_order` list in the notebook to match your TML filenames

### Two Approaches

| Feature | Model (implemented) | Flat View (alternative) |
|---------|-------------------|----------------------|
| TML files | 7 table + 1 model | 1 table (PAYROLL_SV) |
| Joins | Defined in model | Pre-computed in view |
| Formulas | ThoughtSpot-side | SQL-side (row-level) |
| Synonyms | Yes (Spotter NL) | No |
| AI Context | Yes | No |
| Maintenance | Update model TML | Update SQL view |
| Flexibility | High (change formulas) | Low (change view DDL) |

---

## TML Format Reference

### Table TML
```yaml
table:
  name: FACT_PAYROLL
  db: <your_catalog>
  schema: <your_schema>
  db_table: fact_payroll
  connection:
    name: <YOUR-CONNECTION-NAME>
  columns:
  - name: NET_PAY
    db_column_name: net_pay
    properties:
      column_type: MEASURE
      aggregation: SUM
      index_type: DONT_INDEX
    db_column_properties:
      data_type: DOUBLE
```

### Model TML
```yaml
model:
  name: PAYROLL_MODEL
  formulas:
  - id: formula_Net Pay
    name: Net Pay
    expr: "sum ( [FACT_PAYROLL::NET_PAY] )"
  columns:
  - name: Net Pay
    formula_id: formula_Net Pay
    properties:
      column_type: MEASURE
      synonyms:
      - Take Home Pay
      - Net Salary
      ai_context: "Net compensation after all taxes and deductions."
```

---

## Troubleshooting

| Error | Cause | Fix |
|-------|-------|-----|
| `Connection not found` | TML connection name doesn't match ThoughtSpot | Update `connection.name` in every TML to match exactly |
| `Database does not exist in connection` | Catalog not added to the ThoughtSpot connection | Edit connection in ThoughtSpot → add your catalog |
| `DataType VARCHAR does not match CDW DataType` | Boolean column typed as VARCHAR | Use `data_type: BOOL` for boolean columns |
| `Tables do not exist` | Model imported before tables | Import all table TMLs first, then model |
| `aggregation: NONE` rejected | API doesn't accept explicit NONE | Remove `aggregation` line for attribute columns |
| WARNING on import | No guid, matched by name | Benign — ThoughtSpot auto-matched the object |
| `create_new: True` fails | Object already exists | Switch to `create_new: False` to update |
| Auth failed (401/403) | Token expired or invalid | Re-generate token (Step 4) and update secret |

---

## Key Learnings

1. **Tables before Model** — Table TMLs must be imported before Model TML (the model references tables by name)
2. **BOOL not VARCHAR** — Databricks BOOLEAN columns must use `data_type: BOOL` in TML
3. **UC = lowercase** — All `db`, `schema`, `db_table`, `db_column_name` must be lowercase for Unity Catalog
4. **Connection name is exact** — The `connection.name` in TML must be character-for-character identical to what's in ThoughtSpot
5. **Catalog in connection** — Your Databricks connection in ThoughtSpot must have the catalog listed
6. **Model = Worksheet** — Model TML creates a Worksheet object with joins + formulas + Spotter support
7. **Spotter uses synonyms** — Add `synonyms` and `ai_context` to columns for natural language search

---

## Schema Details

- **Fact Table**: `fact_payroll` (21 columns — pay, taxes, deductions, hours)
- **Dimensions**: `dim_employee`, `dim_department`, `dim_job_title`, `dim_location`, `dim_pay_period`, `dim_date`
- **Metric View**: `PAYROLL_MV` (18 dimensions, 12 measures including window measures)
- **Canonical Metric**: Net Pay

---

## Support

For questions or issues:
- Check the Troubleshooting table above
- Review [ThoughtSpot TML documentation](https://docs.thoughtspot.com/cloud/latest/tml)
- Review [Databricks Unity Catalog documentation](https://docs.databricks.com/en/data-governance/unity-catalog/index.html)
