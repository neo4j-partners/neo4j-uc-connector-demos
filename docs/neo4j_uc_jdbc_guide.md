# Guide: Neo4j Unity Catalog Connector

This guide explains how to connect to Neo4j from Databricks using a Unity Catalog JDBC connection, including required configuration, supported query patterns, and best practices.

---

## Overview

The Neo4j Unity Catalog Connector lets Databricks users query Neo4j with plain SQL through a Unity Catalog JDBC connection. The connector translates each SQL query to Cypher and runs it in Neo4j. The connector is read-only. It needs three Spark configuration settings on the cluster, described in [Required Spark Configuration](#required-spark-configuration). With those settings in place, queries, aggregates, GROUP BY, HAVING, ORDER BY, and JOINs work through the UC connection. Spark also infers the schema of `remote_query()` results through the connection. This schema inference does not make Neo4j labels browsable as tables in Catalog Explorer.

---

## Prerequisites

### 1. Databricks Preview Features

Enable these preview features in your Databricks workspace:

| Feature | Required For |
|---------|--------------|
| Custom JDBC on UC Compute | Loading custom JDBC drivers in UC connections |
| remote_query table-valued function | Using `remote_query()` SQL function |

### 2. Neo4j Unity Catalog Connector JAR

The connector ships as a single shaded JAR. Download the latest release from [neo4j-unity-catalog-connector releases](https://github.com/neo4j-labs/neo4j-unity-catalog-connector/releases/latest) and upload it to a Unity Catalog Volume:

| JAR | Purpose |
|-----|---------|
| `neo4j-unity-catalog-connector-<version>.jar` | Neo4j Unity Catalog Connector. Bundles the Neo4j JDBC driver, SQL-to-Cypher translator, and Spark subquery cleaner |

See the [neo4j-unity-catalog-connector](https://github.com/neo4j-labs/neo4j-unity-catalog-connector) repo for details on what the JAR contains and how it is built.

The Spark subquery cleaner handles a Spark-specific behavior. When Spark connects through JDBC, it wraps each query in a subquery to probe the result schema, such as `SELECT * FROM (<query>) SPARK_GEN_SUBQ_0 WHERE 1=0`. The cleaner detects this marker, extracts the inner query, and routes it to the right translator. No configuration is needed. See [neo4j_jdbc_cleaner.md](./neo4j_jdbc_cleaner.md) for details.

**Important:** The `java_dependencies` option in `CREATE CONNECTION TYPE JDBC` only supports Unity Catalog Volume paths, such as `/Volumes/catalog/schema/jars/`. Cluster-installed libraries cannot be referenced here. Maven coordinates and JARs uploaded as cluster libraries belong to a separate library system. JARs must be uploaded to a UC Volume and referenced by their Volume path.

Example path: `/Volumes/catalog/schema/jars/`

### 3. Cluster Libraries

For UC JDBC connections, cluster libraries are **not used**. The `java_dependencies` option only accepts UC Volume paths. Cluster-installed libraries (Maven coordinates or uploaded JARs) cannot be referenced in `CREATE CONNECTION`. The JDBC JARs must be stored in a UC Volume.

---

## Required Spark Configuration

Databricks runs custom JDBC drivers in an isolated JVM sandbox called SafeSpark.

**Critical:** Add these settings to your Databricks cluster to prevent SafeSpark sandbox memory exhaustion:

```
spark.databricks.safespark.jdbcSandbox.jvm.maxMetaspace.mib 128
spark.databricks.safespark.jdbcSandbox.jvm.xmx.mib 300
spark.databricks.safespark.jdbcSandbox.size.default.mib 512
```

Without these settings, queries fail with: `Connection was closed before the operation completed`

**Why this is needed:** The Neo4j JDBC driver needs more metaspace for class loading than the default SafeSpark allocation provides. When metaspace runs out during driver initialization, the sandbox JVM crashes and the connection closes.

---

## Creating the Unity Catalog Connection

```sql
CREATE CONNECTION neo4j_connection TYPE JDBC
ENVIRONMENT (
  java_dependencies '[
    "/Volumes/catalog/schema/jars/neo4j-unity-catalog-connector-<version>.jar"
  ]'
)
OPTIONS (
  url 'jdbc:neo4j+s://your-host:7687/neo4j?enableSQLTranslation=true',
  user secret('scope', 'neo4j-user'),
  password secret('scope', 'neo4j-password'),
  driver 'org.neo4j.jdbc.Neo4jDriver',
  externalOptionsAllowList 'dbtable,query,customSchema'
)
```

**Key options:**
- `enableSQLTranslation=true` - Enables automatic SQL-to-Cypher translation
- `externalOptionsAllowList` - Allows passing `customSchema` at query time

---

## Querying Neo4j through UC

There are two ways to call the UC JDBC connection from Databricks. **`remote_query()` is the recommended pattern.** It is pure SQL, and it supports single-statement joins with Delta tables. The getting-started notebooks use it throughout. The DataFrame API is a secondary option for cases that need fine-grained PySpark control or hit a `remote_query()` limitation.

### Method 1: remote_query() (recommended)

```sql
SELECT * FROM remote_query(
    'neo4j_connection',
    query => 'SELECT COUNT(*) AS cnt FROM Flight'
)
```

`remote_query()` is a Databricks SQL table-valued function that sends the inner SQL string verbatim to the foreign source through the UC connection. Aggregations in the inner query run inside Neo4j, so only summarized rows cross the wire:

```sql
SELECT operator, flight_count
FROM remote_query('neo4j_connection',
    query => 'SELECT operator, COUNT(*) AS flight_count
              FROM Flight
              GROUP BY operator
              HAVING COUNT(*) > 0'
)
ORDER BY flight_count DESC
```

Databricks treats the result as a relation, so it can be joined with Delta tables in the same `spark.sql(...)` call:

```sql
SELECT t.aircraftId, AVG(r.value) AS avg_value
FROM remote_query('neo4j_connection',
    query => 'SELECT a.aircraftId AS aircraftId, s.sensorId AS sensorId
              FROM Aircraft a
              NATURAL JOIN HAS_SYSTEM r1
              NATURAL JOIN System sys
              NATURAL JOIN HAS_SENSOR r2
              NATURAL JOIN Sensor s'
) AS t
LEFT JOIN sensor_readings r ON r.sensorId = t.sensorId
GROUP BY t.aircraftId
```

**Why GROUP BY queries end with `HAVING COUNT(*) > 0`:** Databricks can reuse a cached result for a `remote_query()` call on a warm cluster. For pure `GROUP BY` queries, that reused result can be empty, even though the same query returned rows on its first run. The trailing `HAVING COUNT(*) > 0` does not change which rows come back. It forces Databricks to evaluate the query again. This behavior affects only `remote_query()`. DataFrame API reads are not affected. See [Troubleshooting](https://neo4j-partners.github.io/neo4j-uc-connector-demos/neo4j-uc-integration-docs/1.0/troubleshooting.html) for the full description.

### Method 2: Spark DataFrame API (secondary)

```python
df = spark.read.format("jdbc") \
    .option("databricks.connection", "neo4j_connection") \
    .option("query", "SELECT COUNT(*) AS cnt FROM Flight") \
    .option("customSchema", "cnt LONG") \
    .load()

df.show()
```

The DataFrame API returns a Spark DataFrame and is useful when you need PySpark transformations between the Neo4j read and the join. It requires `customSchema` for every query: Neo4j JDBC returns `NullType()` during Spark's schema inference, which fails without an explicit schema hint. `remote_query()` handles schema inference internally and does not need `customSchema`.

---

## Validated Test Results

The following results are from testing against a Neo4j Aura instance. These results came from an earlier, larger test dataset. The counts therefore differ from the aircraft dataset in this repo, which has 20 aircraft and 800 flights.

| Test | Status | Result |
|------|--------|--------|
| Basic Query (`SELECT 1`) | **PASS** | 1 |
| COUNT Aggregate | **PASS** | 2,400 flights |
| Multiple Aggregates (COUNT, MIN, MAX) | **PASS** | 60 total, AC1001-AC1020 |
| COUNT DISTINCT | **PASS** | 3 unique manufacturers |
| Aggregate with WHERE (equals) | **PASS** | 15 Boeing aircraft |
| Aggregate with WHERE (IN clause) | **PASS** | 45 Boeing+Airbus aircraft |
| Aggregate with WHERE (AND) | **PASS** | 15 Boeing with model |
| Aggregate with WHERE (IS NOT NULL) | **PASS** | 60 aircraft with icao24 |
| JOIN with Aggregate (2-hop) | **PASS** | 11,200 relationships |
| GROUP BY | **PASS** | Implicit and explicit WITH-clause grouping |
| ORDER BY | **PASS** | Including aggregate alias resolution |
| HAVING | **PASS** | Simple, compound, and mixed aggregates |
| LIMIT / OFFSET | **PASS** | Correct attachment to final RETURN |
| DISTINCT + GROUP BY | **PASS** | Correct RETURN DISTINCT placement |

**Success Rate: 100%** (14/14 listed patterns passed)

---

## Supported Query Patterns

These SQL patterns have been validated to work through Unity Catalog JDBC. The `Result` comments come from the same earlier, larger test dataset as the table above. The aircraft dataset in this repo has 20 aircraft, 5 of them Boeing, 800 flights, and 800 `DEPARTS_FROM` relationships. Queries against it return smaller counts.

### Simple Expressions
```sql
SELECT 1 AS test
-- Result: 1
```

### Aggregates (COUNT, MIN, MAX, SUM, AVG)
```sql
SELECT COUNT(*) AS total FROM Flight
-- Result: 2,400
```

### Multiple Aggregates
```sql
SELECT COUNT(*) AS total,
       MIN(aircraftId) AS first_id,
       MAX(aircraftId) AS last_id
FROM Aircraft
-- Result: {total: 60, first_id: 'AC1001', last_id: 'AC1020'}
```

### COUNT DISTINCT
```sql
SELECT COUNT(DISTINCT manufacturer) AS unique_manufacturers FROM Aircraft
-- Result: 3
```

### Aggregates with WHERE (Multiple Patterns)
```sql
-- Equals
SELECT COUNT(*) AS boeing_count
FROM Aircraft
WHERE manufacturer = 'Boeing'
-- Result: 15

-- IN clause
SELECT COUNT(*) AS cnt
FROM Aircraft
WHERE manufacturer IN ('Boeing', 'Airbus')
-- Result: 45

-- AND with IS NOT NULL
SELECT COUNT(*) AS cnt
FROM Aircraft
WHERE manufacturer = 'Boeing' AND model IS NOT NULL
-- Result: 15

-- IS NOT NULL
SELECT COUNT(*) AS cnt
FROM Aircraft
WHERE icao24 IS NOT NULL
-- Result: 60
```

### Aggregates with JOIN (Graph Traversal)
```sql
SELECT COUNT(*) AS relationship_count
FROM Flight f
NATURAL JOIN DEPARTS_FROM r
NATURAL JOIN Airport a
-- Result: 11,200
```

This translates to Cypher: `MATCH (f:Flight)-[:DEPARTS_FROM]->(a:Airport) RETURN count(*)`

---

## GROUP BY, HAVING, and Other Clauses

The SQL-to-Cypher translator supports GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET, DISTINCT, and their full combinations. Each of these patterns translates to Cypher through UC JDBC:

- **GROUP BY**: implicit grouping (columns match SELECT) and explicit WITH-clause generation (columns differ from SELECT)
- **HAVING**: simple conditions, compound conditions (AND/OR), mixed SELECT/HAVING aggregates, HAVING without GROUP BY (implicit single-group), HAVING on non-aggregate GROUP BY columns
- **ORDER BY on aggregate aliases**: `ORDER BY cnt` where `cnt` aliases `count(*)`, with correct alias resolution after WITH clauses
- **DISTINCT with GROUP BY/HAVING**: correct `RETURN DISTINCT` placement
- **LIMIT and OFFSET with WITH clauses**: correct attachment to the final RETURN
- **WHERE + GROUP BY combinations**: WHERE filters before aggregation, HAVING filters after
- **JOIN + GROUP BY**: aggregation across relationships, with and without WITH clauses
- **COUNT(DISTINCT) in HAVING**: the DISTINCT flag is preserved through the entire pipeline
- **Compound HAVING with multiple aggregates**: each HAVING-only aggregate gets a hidden WITH column; aggregates already in SELECT are deduplicated
- **Additional aggregate functions**: `percentileCont`, `percentileDisc`, `stDev` (stddev_samp), `stDevP` (stddev_pop)
- **Full clause combinations**: all of the above working together: WHERE + GROUP BY + HAVING + DISTINCT + ORDER BY + LIMIT + OFFSET

> **Note:** All aggregation support applies to node properties only; aggregating over relationship properties remains Cypher-only.

### GROUP BY Examples

```sql
-- Implicit grouping (GROUP BY columns match SELECT)
SELECT name, count(*) FROM People p GROUP BY name
-- Cypher: MATCH (p:People) RETURN p.name AS name, count(*)

-- GROUP BY column not in SELECT (WITH clause generated)
SELECT sum(age) FROM People p GROUP BY name
-- Cypher: MATCH (p:People) WITH sum(p.age) AS __with_col_0, p.name AS __group_col_1 RETURN __with_col_0
```

### HAVING Examples

```sql
-- HAVING with alias
SELECT name, count(*) AS cnt FROM People p GROUP BY name HAVING cnt > 5
-- Cypher: MATCH (p:People) WITH p.name AS name, count(*) AS cnt WHERE cnt > 5 RETURN name, cnt

-- HAVING with aggregate not in SELECT
SELECT name FROM People p GROUP BY name HAVING count(*) > 5
-- Cypher: MATCH (p:People) WITH p.name AS name, count(*) AS __having_col_0 WHERE __having_col_0 > 5 RETURN name
```

### Full Combination Example

```sql
SELECT DISTINCT department, count(*) AS cnt, max(age) AS max_age
FROM People p WHERE age > 18
GROUP BY department HAVING count(*) > 1 AND max(age) > 25
ORDER BY cnt DESC LIMIT 10 OFFSET 2
-- Cypher: MATCH (p:People) WHERE p.age > 18
--         WITH p.department AS department, count(*) AS cnt, max(p.age) AS max_age
--         WHERE (cnt > 1 AND max_age > 25)
--         RETURN DISTINCT department, cnt, max_age ORDER BY cnt DESC SKIP 2 LIMIT 10
```

> **Not supported:** relationship property aggregation (aggregating over properties stored on Neo4j relationships). This is outside the UC JDBC SQL surface.

## Unsupported Query Patterns

These patterns **do not work** through UC JDBC:

| Pattern | Why It Fails |
|---------|--------------|
| Relationship property aggregation | SQL has no syntax for referencing properties on join edges |
| User-written derived-table subqueries, such as `SELECT * FROM (...) alias` | The SQL-to-Cypher translator does not support them. The Spark subquery cleaner only removes the `SPARK_GEN_SUBQ_N` wrappers that Spark adds itself. |

### Alternative

Model relationship metrics as node properties or materialized tables before querying through UC JDBC. In the property graph model, relationships carry their own properties (for example, `claimCount` on a relationship), but SQL has no concept of a join edge carrying data.

---

## SQL-to-Cypher Translation Reference

The Neo4j JDBC driver automatically translates SQL to Cypher when `enableSQLTranslation=true`:

| SQL | Cypher |
|-----|--------|
| `SELECT COUNT(*) FROM Flight` | `MATCH (n:Flight) RETURN count(n)` |
| `SELECT COUNT(DISTINCT manufacturer) FROM Aircraft` | `MATCH (n:Aircraft) RETURN count(DISTINCT n.manufacturer)` |
| `SELECT COUNT(*) FROM Aircraft WHERE manufacturer = 'Boeing'` | `MATCH (n:Aircraft) WHERE n.manufacturer = 'Boeing' RETURN count(n)` |
| `FROM A NATURAL JOIN REL NATURAL JOIN B` | `MATCH (a:A)-[:REL]->(b:B)` |
| `SELECT name, count(*) FROM People p GROUP BY name` | `MATCH (p:People) RETURN p.name AS name, count(*)` |
| `SELECT sum(age) FROM People p GROUP BY name` | `MATCH (p:People) WITH sum(p.age) AS __with_col_0, p.name AS __group_col_1 RETURN __with_col_0` |
| `SELECT name, count(*) AS cnt FROM People p GROUP BY name HAVING cnt > 5` | `MATCH (p:People) WITH p.name AS name, count(*) AS cnt WHERE cnt > 5 RETURN name, cnt` |
| `SELECT name FROM People p GROUP BY name HAVING count(*) > 5` | `MATCH (p:People) WITH p.name AS name, count(*) AS __having_col_0 WHERE __having_col_0 > 5 RETURN name` |
| `SELECT name FROM People p GROUP BY name HAVING count(*) > 5 AND max(age) > 50` | `MATCH (p:People) WITH p.name AS name, count(*) AS __having_col_0, max(p.age) AS __having_col_1 WHERE (__having_col_0 > 5 AND __having_col_1 > 50) RETURN name` |
| `SELECT sum(age) FROM People p GROUP BY name ORDER BY sum(age)` | `MATCH (p:People) WITH sum(p.age) AS __with_col_0, p.name AS __group_col_1 RETURN __with_col_0 ORDER BY __with_col_0` |
| `SELECT c.name, count(*) FROM Customers c JOIN Orders o ON c.id = o.customer_id GROUP BY c.name` | `MATCH (c:Customers)<-[customer_id:CUSTOMER_ID]-(o:Orders) RETURN c.name, count(*)` |
| `SELECT DISTINCT name FROM People p GROUP BY name HAVING count(*) > 5 ORDER BY name LIMIT 10 OFFSET 5` | `MATCH (p:People) WITH p.name AS name, count(*) AS __having_col_0 WHERE __having_col_0 > 5 RETURN DISTINCT name ORDER BY name SKIP 5 LIMIT 10` |

See [Neo4j JDBC SQL2Cypher docs](https://neo4j.com/docs/jdbc-manual/current/sql2cypher/) for complete translation rules.

---

## Best Practices

### 1. Always Use customSchema with the DataFrame API

If you use the DataFrame API (Method 2) rather than `remote_query()` (Method 1), every read must include an explicit `customSchema`. Neo4j JDBC returns `NullType()` during Spark's schema inference, which fails without it.

```python
# Good
df = spark.read.format("jdbc") \
    .option("databricks.connection", "neo4j_connection") \
    .option("query", "SELECT COUNT(*) AS cnt FROM Flight") \
    .option("customSchema", "cnt LONG") \  # Required!
    .load()

# Bad - will fail with NullType errors
df = spark.read.format("jdbc") \
    .option("databricks.connection", "neo4j_connection") \
    .option("query", "SELECT COUNT(*) AS cnt FROM Flight") \
    .load()
```

`remote_query()` (Method 1) handles schema inference internally; the `customSchema` requirement does not apply to it.

### 2. Use Aggregates and GROUP BY for UC JDBC

UC JDBC works well for row-level reads, aggregate queries, graph traversal counts, GROUP BY, HAVING, ORDER BY, and LIMIT through `remote_query()`.

### 3. Use NATURAL JOIN for Relationships

```sql
-- Query relationships between nodes
SELECT COUNT(*) AS cnt
FROM Flight f
NATURAL JOIN DEPARTS_FROM r
NATURAL JOIN Airport a
```

The relationship type becomes the "table" name in the JOIN.

### 4. Store Credentials in Secrets

```sql
CREATE CONNECTION neo4j_connection TYPE JDBC
OPTIONS (
  user secret('neo4j-scope', 'username'),
  password secret('neo4j-scope', 'password'),
  ...
)
```

### 5. Create a Helper Function for Tests

```python
def query_neo4j(sql_query):
    """Execute a SQL query against Neo4j via remote_query()."""
    return spark.sql(f"""
        SELECT * FROM remote_query('neo4j_connection',
            query => '{sql_query}'
        )
    """)

# Usage
df = query_neo4j("SELECT COUNT(*) AS cnt FROM Flight")
```

---

## Choosing the Right Integration Method

| Use Case | Recommended Method | JAR Source |
|----------|-------------------|------------|
| Aggregate analytics (COUNT, SUM, etc.) | UC JDBC via `remote_query()` | UC Volume (`java_dependencies`) |
| GROUP BY / HAVING analytics | UC JDBC via `remote_query()` | UC Volume (`java_dependencies`) |
| Graph traversal counts | UC JDBC via `remote_query()` with NATURAL JOIN | UC Volume (`java_dependencies`) |
| Cross-source SQL joins with Delta (single statement) | UC JDBC via `remote_query()` | UC Volume (`java_dependencies`) |
| Genie / AI/BI Dashboards | Materialized Delta tables (loaded via `remote_query()`) | UC Volume (`java_dependencies`) |
| PySpark-driven transformations between read and join | UC JDBC via DataFrame API | UC Volume (`java_dependencies`) |
| Row-level data access | UC JDBC via `remote_query()` | UC Volume (`java_dependencies`) |
| Complex Cypher queries (variable-length paths, OPTIONAL MATCH) | Outside this UC JDBC SQL demo | N/A |
| Relationship property aggregation | Outside this UC JDBC SQL demo | N/A |
| Ad-hoc exploration | UC JDBC via `remote_query()` | UC Volume (`java_dependencies`) |

---

## Troubleshooting

### "Connection was closed before the operation completed"

**Cause:** SafeSpark sandbox ran out of memory.

**Fix:** Add these Spark settings to your cluster:
```
spark.databricks.safespark.jdbcSandbox.jvm.maxMetaspace.mib 128
spark.databricks.safespark.jdbcSandbox.jvm.xmx.mib 300
spark.databricks.safespark.jdbcSandbox.size.default.mib 512
```

### "syntax error or access rule violation - invalid syntax"

**Cause:** The query uses a pattern the UC SQL surface does not support. Examples are relationship property aggregation and user-written derived-table subqueries.

**Fix:** Rewrite the query into the supported UC JDBC SQL surface, or materialize the needed relationship metrics first.

### "No column has been read prior to this call" / NullType errors

**Cause:** Missing `customSchema` option.

**Fix:** Always specify `customSchema` with explicit column types.

### GROUP BY query in `remote_query()` returns 0 rows after working once

**Cause:** Databricks reused an empty cached result for the `remote_query()` call on a warm cluster.

**Fix:** Append `HAVING COUNT(*) > 0` to the inner query. See [Method 1: remote_query()](#method-1-remote_query-recommended) for details.

---

## References

### Documentation
- [Neo4j JDBC Driver Documentation](https://neo4j.com/docs/jdbc-manual/current/)
- [Neo4j SQL2Cypher Translation](https://neo4j.com/docs/jdbc-manual/current/sql2cypher/)
- [Databricks Unity Catalog JDBC](https://docs.databricks.com/aws/en/connect/jdbc-connection)
- [Spark JDBC Data Sources](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)

### Notebooks

| File | Description |
|------|-------------|
| `getting-started/01-neo4j-uc-connection-setup.ipynb` | Create the UC JDBC connection and run basic SQL queries |
| `getting-started/02-federated-queries.ipynb` | Federated queries joining Neo4j graph topology with Delta |
| `getting-started/03-materialized-tables.ipynb` | Materialize Neo4j node labels as managed Delta tables |
