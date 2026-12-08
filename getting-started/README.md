# Getting Started: Neo4j + Databricks Unity Catalog Federation

An aircraft operations graph stores which aircraft have which sensors, how systems are connected, and which flights experienced delays. A lakehouse stores the actual sensor telemetry: 172,800 hourly readings from 160 sensors over 45 days. An analyst needs both in the same query: traverse graph topology in Neo4j to find relevant sensors, then join against the time-series readings in Delta. Neither system can answer that question alone.

These notebooks walk through the integration pattern that connects Neo4j to Databricks through Unity Catalog's JDBC support. The connector translates SQL to Cypher automatically, so Spark treats Neo4j labels like tables. The progression moves from loading the graph, to validating the connection, to running federated queries across both systems.

## Architecture

```
                  ┌─────────────────────────┐
                  │        Spark SQL        │
                  └────────────┬────────────┘
                               │
                 ┌─────────────┴─────────────┐
                 │                           │
                 ▼                           ▼
          ┌────────────┐              ┌────────────┐
          │ Delta      │              │ UC JDBC    │
          │ Tables     │              │ Connection │
          │            │              │            │
          │ sensor_    │              │ SQL→Cypher │
          │ readings   │              │ translation│
          └────────────┘              └─────┬──────┘
                                            │
                                            ▼
                                    ┌──────────────┐
                                    │  Neo4j Aura  │
                                    │              │
                                    │  Aircraft    │
                                    │  System      │
                                    │  Sensor      │
                                    │  Flight      │
                                    │  Delay       │
                                    └──────────────┘
```

## Data Model

The dataset is an aircraft digital twin: 20 aircraft across four operators (ExampleAir, SkyWays, RegionalCo, NorthernJet), each with systems, components, sensors, flights, maintenance events, and delays.

**Neo4j (graph-native data)**
- 20 Aircraft nodes with `aircraftId`, `model`, `manufacturer`, `operator`
- 80 System nodes linked by `HAS_SYSTEM` relationships
- 320 Component nodes linked by `HAS_COMPONENT`
- 160 Sensor nodes linked by `HAS_SENSOR`
- 800 Flight nodes with `HAS_DELAY` and `DEPARTS_FROM`/`ARRIVES_AT` airport connections
- 300 MaintenanceEvent nodes linked by `HAS_EVENT`
- 514 Delay nodes
- 12 Airport nodes

**Databricks Delta (tabular data)**
- `sensor_readings`: 172,800 rows with `readingId`, `sensorId`, `ts`, `value`

The `sensorId` is the join key across both systems. Graph topology answers which sensors belong to which aircraft systems; Delta analytics answers what those sensors actually measured.

## Notebooks

### 00: Load Graph

Loads the full aircraft digital twin dataset into Neo4j from CSV files in a UC Volume. Clears any existing data, creates indexes on all ID properties, loads all eight node types, creates all eight relationship types, and verifies expected counts.

Run this once before the other notebooks.

### 01: Connection Setup

Creates the Unity Catalog JDBC connection that downstream notebooks use for federation. Validates it with a trivial `remote_query()` call, then runs three basic queries against Neo4j (two `COUNT(*)` queries and a `GROUP BY` aggregate) to confirm SQL-to-Cypher translation works end to end.

The UC JDBC connection created here is reused by notebook 02.

### 02: Federated Queries

Runs three single-statement federated queries via `remote_query()`. Each `spark.sql()` call embeds a `remote_query()` against the Neo4j JDBC connection and joins the result with Delta tables in pure SQL. No client-side DataFrame join is needed. Query 1 joins Neo4j graph topology (Aircraft → System → Sensor via NATURAL JOIN, translated to Cypher) with Delta sensor statistics. Query 2 combines Neo4j maintenance event counts with Delta sensor averages per aircraft. Query 3 runs pure Neo4j graph analytics on flight operations and delay causes. This notebook also creates the `sensor_readings` Delta table in its setup section.

## Setup

### Prerequisites

#### 1. Databricks Preview Features

Enable these preview features in your Databricks workspace when running below Runtime 18.1 or Databricks SQL 2025.40:

| Feature | Required For |
|---------|--------------|
| Custom JDBC on UC Compute | Loading custom JDBC drivers in UC connections |
| remote_query table-valued function | Using `remote_query()` SQL function |

#### 2. Neo4j Aura Instance

A Neo4j Aura instance. The notebooks use the `neo4j+s://` URI scheme (TLS), which is the default for Aura.

#### 3. Neo4j Unity Catalog Connector JAR

Download the latest release from [neo4j-unity-catalog-connector releases](https://github.com/neo4j-labs/neo4j-unity-catalog-connector/releases/latest) and upload it to a Unity Catalog Volume.

The `java_dependencies` option in `CREATE CONNECTION TYPE JDBC` only accepts UC Volume paths (e.g., `/Volumes/catalog/schema/jars/neo4j-unity-catalog-connector.jar`). The JAR must be in a UC Volume.

#### 4. Cluster Libraries

For UC JDBC connections, the `java_dependencies` option in `CREATE CONNECTION` references the connector JAR in a UC Volume. Cluster-installed JAR libraries are not used by the UC connection.

Notebook `00-load-graph.ipynb` uses the Neo4j Python driver only to seed the sample graph before the UC connector demos begin:

| Library | Version | Purpose |
|---------|---------|---------|
| neo4j (Python) | 6.0+ | Initial sample graph load in notebook 00 |

### Required Spark Configuration

Add these settings to your Databricks cluster configuration:

```
spark.databricks.safespark.jdbcSandbox.jvm.maxMetaspace.mib 128
spark.databricks.safespark.jdbcSandbox.jvm.xmx.mib 300
spark.databricks.safespark.jdbcSandbox.size.default.mib 512
```

Without these settings, UC JDBC connections to Neo4j will fail with: `Connection was closed before the operation completed`

The [UC JDBC guide](../docs/neo4j_uc_jdbc_guide.md) explains why the SafeSpark sandbox needs these settings.

### Configure `.env`

Configuration for every script in this repo lives in a single `.env` file at the
repo root. Copy the sample and fill in `UC_CATALOG`, `UC_SCHEMA`, `UC_VOLUME`,
`JDBC_JAR_PATH`, `UC_CONNECTION_NAME`, `LAKEHOUSE_SCHEMA`,
`DATABRICKS_PROFILE`, and the Neo4j credentials:

```bash
cp .env.sample .env
```

### Upload CSV Data

CSV files are in `getting-started/data/aircraft_digital_twin_data/`. Upload them
to your UC Volume before running the notebooks:

```bash
./getting-started/upload_data.sh
```

This creates the configured UC schema and managed volume when needed, then
copies all CSV files to `/Volumes/{UC_CATALOG}/{UC_SCHEMA}/{UC_VOLUME}/`.

### Load Neo4j Locally (without Databricks)

For local testing, `load_local.py` seeds the same aircraft graph directly from
the CSV files in `getting-started/data/aircraft_digital_twin_data/` using the
Neo4j Python driver. It is a standalone counterpart to notebook
`00-load-graph.ipynb` and `validation/scripts/run_00_load_graph.py`, with no
Databricks, UC Volume, or Spark required:

```bash
uv run getting-started/load_local.py
```

It reads `NEO4J_URI`, `NEO4J_USERNAME`, `NEO4J_PASSWORD`, and `NEO4J_DATABASE`
from the repo-root `.env`, clears any existing data, creates indexes, loads all
node and relationship types, and verifies the node counts. Dependencies
(`neo4j`, `python-dotenv`) are declared inline via PEP 723, so `uv run`
installs them automatically.

### Set Up Databricks Secrets

Notebooks use Databricks secrets for Neo4j credentials, UC volume settings, the
JDBC JAR path, and the UC connection name rather than hardcoded values. Set up
the secret scope from the root `.env`:

```bash
./create_secrets.sh
```

This creates a secret scope named `neo4j-uc-demos` and stores `NEO4J_URI`,
`NEO4J_USERNAME`, `NEO4J_PASSWORD`, `UC_CATALOG`, `UC_SCHEMA`, `UC_VOLUME`,
`JDBC_JAR_PATH`, and `UC_CONNECTION_NAME` as secrets for the tutorial notebooks.
It also stores `LAKEHOUSE_SCHEMA` for the advanced notebooks. The scope name
comes from `DATABRICKS_SECRET_SCOPE` in `.env`. The notebooks read the scope
`neo4j-uc-demos` by name, so if you change it, also change `SECRET_SCOPE` in each
notebook's configuration cell.

The notebooks retrieve configuration at runtime:

```python
SECRET_SCOPE = "neo4j-uc-demos"
NEO4J_URI = dbutils.secrets.get(scope=SECRET_SCOPE, key="NEO4J_URI")
NEO4J_USERNAME = dbutils.secrets.get(scope=SECRET_SCOPE, key="NEO4J_USERNAME")
NEO4J_PASSWORD = dbutils.secrets.get(scope=SECRET_SCOPE, key="NEO4J_PASSWORD")
UC_CATALOG = dbutils.secrets.get(scope=SECRET_SCOPE, key="UC_CATALOG")
```

For the full reference on connection setup, query patterns, and troubleshooting, see [docs/neo4j_uc_jdbc_guide.md](../docs/neo4j_uc_jdbc_guide.md).

## Getting Started

1. Copy and fill in the root config: `cp .env.sample .env`
2. Upload CSV data: `./getting-started/upload_data.sh`
3. Create secrets: `./create_secrets.sh`
4. Open each notebook. The configuration cell reads from the Databricks secret scope populated by `./create_secrets.sh`, so the notebooks do not need local `.env` values entered manually.
5. Run `00-load-graph.ipynb` to load the aircraft graph into Neo4j.
6. Run `01-neo4j-uc-connection-setup.ipynb` to create the UC JDBC connection and validate it with `remote_query()`.
7. Run `02-federated-queries.ipynb` for live federated queries (this notebook also creates the `sensor_readings` Delta table in its setup section).

## Tradeoffs

**Live `remote_query()`.** Notebook 02 calls Neo4j on every read via `remote_query()`, so results reflect the current graph state. The inner SQL is limited to what the connector's SQL-to-Cypher translator supports (aggregates, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, NATURAL JOIN traversals).

**camelCase properties.** Neo4j best practice uses camelCase for property names (`aircraftId`, `sensorId`, `flightId`). Graph properties and Delta tables in these notebooks follow that convention. Raw CSV import headers may use snake_case, but the notebooks normalize them when creating Delta tables.

**Data volume.** The dataset uses 20 aircraft and 172,800 sensor readings, small enough for quick iteration. The same patterns apply to larger graphs.
