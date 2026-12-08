# Advanced Patterns: Neo4j Unity Catalog Connector

Advanced Databricks notebooks that build on the four-step tutorial in
[`../getting-started`](../getting-started). Run the tutorial first to load the
aircraft digital twin graph and create the UC JDBC connection. These notebooks
assume that baseline is already in place.

## Notebooks

| Notebook | Topic |
|----------|-------|
| `05_metadata_sync_external_api.ipynb` | Register the Neo4j schema through the UC External Metadata API (no data copy) |
| `06_new_federated_queries.ipynb` | Advanced `remote_query()` patterns combining Neo4j graph aggregates and Delta joins |
| `07_performance_diagnostics.ipynb` | Probe latency and throughput characteristics of the federation paths |

For the materialization pattern (reading Neo4j via UC JDBC and writing managed Delta tables), see [`../getting-started/03-materialized-tables.ipynb`](../getting-started/03-materialized-tables.ipynb), which also shows how Unity Catalog tracks the materialized schema automatically.

For programmatic versions of these flows, see [`../validation`](../validation).
The connector's own SQL-to-Cypher test suite lives in the
[neo4j-unity-catalog-connector](https://github.com/neo4j-labs/neo4j-unity-catalog-connector) repo.

## Prerequisites

### 1. Connector JAR in a UC Volume

Download the latest Neo4j Unity Catalog Connector JAR from
[neo4j-unity-catalog-connector releases](https://github.com/neo4j-labs/neo4j-unity-catalog-connector/releases/latest)
and upload it to a UC Volume:

```sql
CREATE SCHEMA IF NOT EXISTS main.jdbc_drivers;
CREATE VOLUME IF NOT EXISTS main.jdbc_drivers.jars;
```

Upload to `/Volumes/main/jdbc_drivers/jars/neo4j-unity-catalog-connector-<version>.jar`.

### 2. Databricks Secrets

Configuration and secrets live in the repo-root `.env` and are provisioned by
the `create_secrets.sh` script:

```bash
# From the repo root:
cp .env.sample .env
# Edit .env with your Neo4j credentials
./create_secrets.sh
```

`create_secrets.sh` stores Neo4j credentials plus shared UC, JDBC, and
`LAKEHOUSE_SCHEMA` settings in the scope named by `DATABRICKS_SECRET_SCOPE`
(default `neo4j-uc-demos`). The advanced notebooks read their connection and
catalog configuration from that scope. They read `neo4j-uc-demos` by name, so if
you change the scope, also change `SECRET_SCOPE` in each notebook.

### 3. Cluster Requirements

| Requirement | Metadata Sync (External API) | Federated Queries | Performance Diagnostics |
|-------------|------------------------------|-------------------|------------------------|
| Access mode | Any | Standard or dedicated | **Dedicated (single user)** |
| Neo4j Unity Catalog Connector | Not needed | Required | Required |
| Neo4j Python driver | Required | Not needed | Required |
| Neo4j Spark Connector | Not needed | Not needed | Required |
| SafeSpark sandbox settings | Not needed | **Required** | **Required** |

SafeSpark sandbox settings:

```text
spark.databricks.safespark.jdbcSandbox.jvm.maxMetaspace.mib 128
spark.databricks.safespark.jdbcSandbox.jvm.xmx.mib 300
spark.databricks.safespark.jdbcSandbox.size.default.mib 512
```

## Reference Documentation

- [`../docs/neo4j_uc_jdbc_guide.md`](../docs/neo4j_uc_jdbc_guide.md): UC JDBC connection setup
- [`../docs/metadata_synchronization.md`](../docs/metadata_synchronization.md): Metadata sync design
- [Neo4j JDBC Driver Manual](https://neo4j.com/docs/jdbc-manual/current/)
- [Databricks JDBC Unity Catalog Connection](https://docs.databricks.com/aws/en/connect/jdbc-connection)
