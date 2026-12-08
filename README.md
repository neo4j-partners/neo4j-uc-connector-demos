# Neo4j Unity Catalog Connector Demos

**Documentation Site:** [https://neo4j-partners.github.io/neo4j-uc-connector-demos](https://neo4j-partners.github.io/neo4j-uc-connector-demos)

## What This Project Does

Many companies keep important data in two places. Databricks holds the tables: transactions, sensor readings, and years of history. Neo4j holds the connections: which parts belong to which machine, which accounts share a phone number, which supplier feeds which plant.

The most useful questions often need both. Until now, answering them meant one of two things. Someone had to learn Cypher, Neo4j's query language, or someone had to build a pipeline that copies graph data into the lakehouse.

The [Neo4j Unity Catalog Connector](https://github.com/neo4j-labs/neo4j-unity-catalog-connector) removes both steps. An analyst writes ordinary SQL in Databricks. The connector translates the Neo4j part of the query into Cypher, runs it on the graph, and returns plain rows. Databricks then joins those rows with Delta tables in the same query. The analyst gets one result table and never sees Cypher.

The connector is read only. It is built for reading and combining data, not for changing the graph.

![Analysts send one SQL query to Databricks. Unity Catalog governs access. Spark sends part of the query to Delta tables and part to Neo4j through the connector, which translates SQL into Cypher. The answers come back joined into one table.](docs/images/neo4j-uc-connector-overview.svg)

### A Quick Example

Take the question: "For each aircraft, what are the average readings of its sensors?" The aircraft, its systems, and its sensors are connected in Neo4j. The sensor readings live in a Delta table. One SQL statement answers it:

```sql
SELECT t.aircraftId, t.sensorId, AVG(r.value) AS avg_reading
FROM remote_query('neo4j_connection',
    query => 'SELECT a.aircraftId AS aircraftId, s.sensorId AS sensorId
              FROM Aircraft a
              NATURAL JOIN HAS_SYSTEM r1
              NATURAL JOIN System sys
              NATURAL JOIN HAS_SENSOR r2
              NATURAL JOIN Sensor s'
) AS t
JOIN sensor_readings r ON r.sensorId = t.sensorId
GROUP BY t.aircraftId, t.sensorId
```

The inner query reads like SQL, but each `NATURAL JOIN` on a relationship name becomes a hop through the graph. The connector turns it into `MATCH (a:Aircraft)-[:HAS_SYSTEM]->(sys:System)-[:HAS_SENSOR]->(s:Sensor)`. Databricks joins the result with the Delta readings. This is a simplified version of Query 1 in `getting-started/02-federated-queries.ipynb`. `neo4j_connection` stands for the name of your UC connection, which comes from `UC_CONNECTION_NAME` in `.env`.

---

## Why It Is Valuable

- **Answer questions that span both systems.** Relationships live in the graph and history lives in the lakehouse. One query now reaches both, so teams stop stitching results together by hand.
- **No new language to learn.** Anyone who knows SQL can read graph data. The connector handles filters, aggregates, `GROUP BY`, `HAVING`, `ORDER BY`, and joins that map to graph traversals.
- **No copy pipelines.** Data stays where it lives. Each query reads the live graph, so results are always current. There are no nightly sync jobs to build, monitor, or fix.
- **One set of controls.** Neo4j access goes through a Unity Catalog connection. It uses the same secrets, permissions, and audit tools as the rest of the lakehouse.
- **Each engine does what it does best.** Graph traversals and graph aggregates run inside Neo4j, and only the summarized rows travel back. Large scans and time-series math run on Delta.
- **Works in the tools people already use.** Results show up in notebooks, the SQL editor, and AI/BI dashboards. Once graph data is materialized as Delta tables, Genie can answer plain-English questions over it.

---

## Who It Helps

| Audience | What they get |
|----------|---------------|
| Data analysts and SQL users | Graph data in plain SQL, with no Cypher to learn |
| BI and dashboard builders | Graph-based metrics next to lakehouse KPIs in AI/BI dashboards |
| Business users | Plain-English answers through Genie over materialized graph tables |
| Data engineers | Fewer pipelines to build and maintain, since most questions can read the graph directly |
| Data scientists and ML engineers | Graph features, such as connections and hierarchy depth, joined with training data in a notebook |
| Platform and governance teams | One control point for Neo4j credentials, permissions, and audit inside Unity Catalog |
| Neo4j and graph teams | Their graph reaches the whole company without writing a custom query for every request |
| Partners and solution architects | A tested, repeatable pattern for showing joint Neo4j and Databricks value |

The pattern fits any domain where connections matter and history lives in tables:

- **Manufacturing and aviation.** Join a component hierarchy with sensor data to spot failing parts. This repo's aircraft digital twin demo shows this case.
- **Supply chain.** Combine a supplier network with inventory and shipment history to see the impact of a disruption.
- **Fraud and risk.** Link account and device networks to transaction history to flag suspicious rings.
- **Customer 360.** Pair an identity graph with purchase and support history.
- **IT operations.** Connect a service dependency graph to logs and incident records to find the root cause of an outage.

---

## Why It Matters to Neo4j Customers

- **More people get value from the graph.** Many Neo4j customers also run Databricks as their main analytics platform. Graph insights often stay with the small team that knows Cypher. With the connector, every SQL user in Databricks can read the graph.
- **The graph joins the governed data estate.** Many organizations want analysts to find and use data through Unity Catalog. The connector brings Neo4j into that model instead of leaving it as a separate system.
- **No duplicate copies.** Teams no longer need to export graph data into the lakehouse to make it usable. That means less storage, less pipeline work, and no stale copies.
- **Graph context makes lakehouse analytics better.** Relationships answer questions that flat tables struggle with, such as "what is connected to this failing part?" Joining that context with lakehouse history gives a fuller answer than either system alone.
- **A clear path to native support.** The connector works today through a custom JDBC connection. It also lays the groundwork for Neo4j as a first-class Lakehouse Federation source. See [Looking Ahead](#looking-ahead-native-lakehouse-federation-support).

Databricks customers benefit too. Teams that already run Neo4j can use it from inside Databricks without switching tools. Their graph becomes one more governed source in the lakehouse.

---

## What This Repo Contains

This repo holds the demos, notebooks, validation jobs, and docs for the connector. The connector JAR itself is built and released from [neo4j-unity-catalog-connector](https://github.com/neo4j-labs/neo4j-unity-catalog-connector).

| Folder | What is inside |
|--------|----------------|
| [`getting-started/`](./getting-started/README.md) | Four notebooks that load a sample graph, connect it to Databricks, run federated queries, and materialize graph data as Delta tables |
| [`advanced-patterns/`](./advanced-patterns/README.md) | Metadata sync through the UC External Metadata API, more `remote_query()` patterns, and performance diagnostics |
| [`validation/`](./validation/README.md) | The same flows as automated Databricks jobs, deployed with a Databricks Asset Bundle for end-to-end testing |
| [`docs/`](./docs) | Reference guides for setup, SQL support, and metadata sync |
| [`site/`](./site) | Source for the [documentation site](https://neo4j-partners.github.io/neo4j-uc-connector-demos) |

The demos cover five patterns:

- **SQL access to Neo4j.** Query the graph with plain SQL through a Unity Catalog connection.
- **Federated queries.** Join Neo4j results with Delta tables in a single SQL statement, with no ETL pipelines.
- **Materialized Delta tables.** Copy Neo4j node labels into managed Delta tables when you need full SQL, `INFORMATION_SCHEMA`, or Genie access.
- **Metadata synchronization.** Make the Neo4j schema browsable in Catalog Explorer.
- **Natural language through Genie.** Ask plain-English questions across graph and lakehouse data.

All queries shown in this repo ran on a live Databricks cluster running Runtime 17.3 LTS connected to Neo4j Aura. The output is real, not mocked.

---

## Quickstart

### Requirements

| Requirement | Details |
|-------------|---------|
| Databricks compute | Standard or dedicated clusters on Runtime 17.3 LTS or above. SQL warehouses must be pro or serverless on Databricks SQL 2025.35 or above, with the "Enable networking for isolated workloads in Serverless SQL Warehouses" preview. |
| Databricks preview features | Enable "Custom JDBC on UC Compute" and "remote_query table-valued function" when running below Runtime 18.1 or Databricks SQL 2025.40. Custom-driver JDBC connections reached Public Preview at those versions. |
| Neo4j | A Neo4j Aura instance. |
| Unity Catalog | An existing catalog that you can create schemas and volumes in. The setup scripts create the schema and volume, not the catalog. |
| Databricks CLI | Installed and authenticated. The setup scripts call `databricks` with the profile in `DATABRICKS_PROFILE`. |
| Connector JAR | The latest JAR from [neo4j-unity-catalog-connector releases](https://github.com/neo4j-labs/neo4j-unity-catalog-connector/releases/latest). Step 4 uploads it. |
| Neo4j Python driver | The `neo4j` package, version 6.0 or later, installed on the cluster. Notebook 00 uses it to load the sample graph. |

### Steps

1. **Configure.** Copy the sample environment file and fill in your values:

   ```bash
   cp .env.sample .env
   ```

   Set `UC_CATALOG`, `UC_SCHEMA`, `UC_VOLUME`, `JDBC_JAR_PATH`, `UC_CONNECTION_NAME`, `LAKEHOUSE_SCHEMA`, `DATABRICKS_PROFILE`, and the Neo4j credentials. Keep `DATABRICKS_SECRET_SCOPE` set to `neo4j-uc-demos`, because the notebooks read that scope by name.

2. **Create secrets.** The notebooks read credentials and settings from a Databricks secret scope instead of hardcoded values. Create the scope from your `.env`:

   ```bash
   ./create_secrets.sh
   ```

3. **Upload the sample data.** The aircraft digital twin CSV files are in `getting-started/data/aircraft_digital_twin_data/`. Upload them to your UC Volume:

   ```bash
   ./getting-started/upload_data.sh
   ```

4. **Upload the connector JAR.** Download the JAR from the [latest release](https://github.com/neo4j-labs/neo4j-unity-catalog-connector/releases/latest). Copy it to the Volume path you set in `JDBC_JAR_PATH`. The volume `upload_data.sh` creates in step 3 works:

   ```bash
   databricks fs cp neo4j-unity-catalog-connector.jar \
     dbfs:/Volumes/<catalog>/<schema>/<volume>/neo4j-unity-catalog-connector.jar \
     --profile <your-profile>
   ```

5. **Configure the cluster.** Databricks runs custom JDBC drivers in an isolated sandbox called SafeSpark. Add these settings to the cluster's Spark config so the sandbox has enough memory for the driver:

   ```text
   spark.databricks.safespark.jdbcSandbox.jvm.maxMetaspace.mib 128
   spark.databricks.safespark.jdbcSandbox.jvm.xmx.mib 300
   spark.databricks.safespark.jdbcSandbox.size.default.mib 512
   ```

6. **Run the notebooks.** Import `getting-started/` into your workspace and run the notebooks in order:

   | Notebook | What it does |
   |----------|--------------|
   | `00-load-graph.ipynb` | Loads the aircraft digital twin dataset into Neo4j |
   | `01-neo4j-uc-connection-setup.ipynb` | Creates the UC connection and runs basic SQL queries against Neo4j |
   | `02-federated-queries.ipynb` | Joins Neo4j graph data with Delta sensor readings in single SQL statements |
   | `03-materialized-tables.ipynb` | Copies Neo4j node labels into managed Delta tables for full SQL and Genie access |

   The dataset has 20 aircraft, 160 sensors, and 800 flights in Neo4j. Its 172,800 sensor readings live in a Delta table.

For cluster details and a full walkthrough, see [getting-started/README.md](./getting-started/README.md). For the connection setup, SQL support, and troubleshooting reference, see [docs/neo4j_uc_jdbc_guide.md](./docs/neo4j_uc_jdbc_guide.md).

---

## Limitations

- **Read only.** The connector reads from Neo4j. It does not write to the graph.
- **Some SQL is not supported.** User-written derived-table subqueries, such as `SELECT * FROM (...) alias`, are not supported. Aggregating relationship properties is also not supported. See the [SQL support reference](./docs/neo4j_uc_jdbc_guide.md#supported-query-patterns).
- **Access control is per connection.** Unity Catalog grants apply to the whole Neo4j connection, not to individual node labels.
- **Neo4j tables are not browsable by default.** The connection does not list Neo4j labels as Unity Catalog tables. Catalog Explorer and Genie need the materialization or metadata sync patterns shown in this repo.
- **Preview features.** The connection relies on Databricks features that are in preview.

---

## Support and License

The Neo4j Unity Catalog Connector is a [Neo4j Labs](https://neo4j.com/labs/) project. Labs projects are community supported and are not officially supported Neo4j products. Please report issues on GitHub. The connector also relies on Databricks preview features, so behavior may change as those features mature.

This repo is licensed under the [Apache License 2.0](./LICENSE).

---

## Looking Ahead: Native Lakehouse Federation Support

The connector works today through a Unity Catalog custom JDBC connection. A possible next step is for Neo4j to become a native Lakehouse Federation source. This is a possible future direction, not a current feature or a Databricks commitment. Native support could add:

- **A foreign catalog.** The full Neo4j schema would appear in Unity Catalog as browsable tables next to Delta tables, with no materialization or metadata sync jobs.
- **Table-level governance.** Grants, tags, and classification would apply to individual Neo4j-backed tables.
- **Lineage and audit.** Queries would show up in `system.access.audit`, with column-level lineage across notebooks, jobs, and dashboards.
- **Broader query pushdown.** Databricks would manage filter, projection, aggregate, and sort pushdown. Joins might be pushed down as graph traversals.
- **Genie and AI/BI dashboards on live graph data.** Neither would need materialized tables first.
- **Service principal support.** Today the connection supports a stored username and password, plus OAuth Machine-to-Machine in Beta.

For the full breakdown, see [docs/neo4j-official-data-source-unlock.md](./docs/neo4j-official-data-source-unlock.md).

---

## Learn More

**Documentation in this repo**

- [Documentation site](https://neo4j-partners.github.io/neo4j-uc-connector-demos): browsable walkthrough of every query
- [neo4j_uc_jdbc_guide.md](./docs/neo4j_uc_jdbc_guide.md): connection setup, SQL support, type mappings, and troubleshooting
- [metadata_synchronization.md](./docs/metadata_synchronization.md): how Neo4j labels and relationships map to Unity Catalog tables
- [neo4j_jdbc_cleaner.md](./docs/neo4j_jdbc_cleaner.md): how the connector handles Spark's schema-probe queries

**External references**

- [Neo4j JDBC Driver](https://neo4j.com/docs/jdbc-manual/current/)
- [Neo4j SQL2Cypher Translation](https://neo4j.com/docs/jdbc-manual/current/sql2cypher/)
- [Databricks Unity Catalog JDBC](https://docs.databricks.com/aws/en/connect/jdbc-connection)
- [Databricks Lakehouse Federation](https://docs.databricks.com/aws/en/query-federation/)
