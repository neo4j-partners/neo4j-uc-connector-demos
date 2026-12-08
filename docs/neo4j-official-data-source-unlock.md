# What Official Federated Data Source Status Unlocks for the Neo4j Unity Catalog Connector

> **Note:** This document describes a possible future direction, not a current feature or a Databricks commitment.

Today the Neo4j Unity Catalog Connector works through Unity Catalog's custom JDBC connection. The custom JDBC connection reached Public Preview at Databricks Runtime 18.1 and Databricks SQL 2025.40. Becoming an officially supported federated data source would unlock the following capabilities.

## Catalog-Level Integration

- **Foreign catalog creation**: `CREATE FOREIGN CATALOG neo4j_graph USING CONNECTION neo4j_conn` would register the Neo4j database as a browsable three-level namespace (`catalog.schema.table`) in Unity Catalog, making graph data discoverable alongside Delta tables
- **Automatic metadata sync**: Node labels and relationship types would appear as tables in Catalog Explorer without manual materialization or External Metadata API registration. Unity Catalog auto-refreshes metadata on query. Manual `REFRESH FOREIGN CATALOG` is also available.
- **Workspace binding**: Foreign catalogs can be bound to specific workspaces, enabling multi-workspace isolation within a single metastore

## Governance and Access Control

- **Table-level permissions**: UC grants (`SELECT`, `USE CATALOG`, `USE SCHEMA`, `BROWSE`) on individual Neo4j-backed tables rather than the current connection-level-only governance where anyone with `USE CONNECTION` can reach all data
- **Data tagging and classification**: Apply governed tags and key-value metadata to individual graph-backed tables for compliance and data discovery
- **Column-level data lineage**: Unity Catalog would automatically track which Neo4j tables and columns are read by notebooks, jobs, and dashboards
- **Per-table audit logging**: Every query against a Neo4j foreign table would appear in `system.access.audit` with full context (who, what table, when, from which notebook/job)

> **Note:** Lakehouse Federation foreign tables are read only. The connector is already read only today, so official status would not remove any current capability.

## Authentication

The JDBC connection already supports Static Credential (username and password) and OAuth Machine-to-Machine, which is in Beta, on the Databricks side. It does not support Unity Catalog credentials or service credentials. Official status would add the following.

- **Connector-level OAuth flows**: Some official connectors, such as Snowflake, support OAuth to the source. A Neo4j connector could expose the same capability. It would store credentials securely in the connection object and hide them from querying users. This capability would need to be built into the Neo4j connector specifically. It is not automatically inherited from official status.
- **Service credential integration**: Native support for Databricks service principals

## Query Performance

- **Improved query pushdown**: Native connectors benefit from Databricks-managed dialect-specific translation with broader coverage: filter, projection, aggregate, and sort pushdown. The current connector already does SQL→Cypher translation via `SqlToCypherTranslator`, but official status would expand what operations are pushed down and tested by Databricks.
- **Join pushdown**: Cross-table joins within the same Neo4j source could be pushed down as graph traversals rather than pulling data into Spark. Databricks documents join pushdown as a supported optimization for native federation connectors with specific requirements; whether Neo4j graph traversals map cleanly to this requires validation.
- **Parallel read optimization**: Connector-specific partitioning strategies tailored to graph data distribution

## AI/BI and Analytics

- **AI/BI Dashboard support**: Neo4j foreign tables queryable via standard Databricks SQL, enabling drag-and-drop dashboard creation against live graph data
- **Genie natural language queries**: Users could ask questions about graph data in plain English. Databricks documents Genie support for Lakehouse Federation foreign tables.
- **Materialized view integration**: `CREATE MATERIALIZED VIEW` directly over Neo4j foreign catalog tables would be possible if Neo4j became a Lakehouse Federation source. Databricks documents materialized views over foreign catalog tables, such as `CREATE MATERIALIZED VIEW xyz AS SELECT * FROM federated_catalog...`. These views would provide caching and incremental refresh.

## What This Replaces

Today, achieving equivalent functionality requires:

- A custom shaded JDBC JAR with SPI-based translator pipeline
- SafeSpark JVM sandbox tuning (`jvm.maxMetaspace.mib`, `jvm.xmx.mib`, `size.default.mib`)
- Manual metadata sync via materialization jobs or the External Metadata API
- Connection-level-only access control (no per-table permissions)
- Materialized Delta tables as a prerequisite for Genie and full SQL support
- Databricks preview features enabled (Custom JDBC on UC Compute, `remote_query` TVF)
- Credentials stored in the connection options as a username and password or as OAuth Machine-to-Machine settings. Unity Catalog credentials and service credentials are not supported.

Official status would collapse this complexity into a first-class, governed, simpler integration.
