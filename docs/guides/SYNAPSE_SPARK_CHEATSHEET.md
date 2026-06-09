# Azure Synapse + PySpark — The Everything Cheat Sheet

A dense, hand-typeable reference for doing *anything* inside **Azure Synapse
Analytics** Spark notebooks and the pipelines that orchestrate them. PySpark
first, type-hinted, copy-paste ready.

> **How to use this.** Each section is self-contained — jump via the TOC and
> Ctrl-F. Code blocks are written to run as-is in a Synapse notebook cell
> (`spark`, `display`, and — after the import below — `mssparkutils` are
> provided by the runtime). Signatures for the Synapse SDK and pipeline
> expressions were checked against Microsoft Learn (June 2026).

> **Conventions used below**
> - `🟦 PySpark` cells assume `from pyspark.sql import functions as F`.
> - Type hints are shown on variables and function signatures throughout.
> - `> ⚠️` = footgun · `> 💡` = tip · `> 📌` = worth knowing.

---

## Table of contents

1. [Notebook environment and session](#1-notebook-environment-and-session)
2. [Magic commands](#2-magic-commands)
3. [mssparkutils notebookutils SDK](#3-mssparkutils-notebookutils-sdk)
4. [Connecting to storage and data stores](#4-connecting-to-storage-and-data-stores)
5. [Reading and writing DataFrames](#5-reading-and-writing-dataframes)
6. [Schema and data types](#6-schema-and-data-types)
7. [DataFrame transformations](#7-dataframe-transformations)
8. [Column functions cookbook](#8-column-functions-cookbook)
9. [Aggregations and grouping](#9-aggregations-and-grouping)
10. [Joins](#10-joins)
11. [Window functions](#11-window-functions)
12. [UDFs and pandas UDFs](#12-udfs-and-pandas-udfs)
13. [Spark SQL](#13-spark-sql)
14. [Delta Lake](#14-delta-lake)
15. [Structured Streaming](#15-structured-streaming)
16. [Performance and tuning](#16-performance-and-tuning)
17. [Synapse pipelines and orchestration](#17-synapse-pipelines-and-orchestration)
18. [Pipeline expression language](#18-pipeline-expression-language)
19. [Triggers](#19-triggers)
20. [Secrets and security](#20-secrets-and-security)
21. [Logging and monitoring](#21-logging-and-monitoring)
22. [Recipes and patterns](#22-recipes-and-patterns)
23. [Gotchas and footguns](#23-gotchas-and-footguns)
24. [Quick reference appendix](#24-quick-reference-appendix)

---

## 1. Notebook environment and session

Synapse hands every notebook a live `SparkSession` named `spark` and a
`SparkContext` named `sc`. **Never call `getOrCreate()` yourself** — you'd
fork a second, misconfigured session.

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

spark: SparkSession  # provided by Synapse — do not recreate
sc = spark.sparkContext

print(spark.version)                       # Spark version, e.g. '3.4.1'
print(sc.applicationId)                    # YARN/Livy app id
print(spark.conf.get("spark.app.name"))
```

### Inspect and set config

```python
# Read a config value
shuffle_parts: str = spark.conf.get("spark.sql.shuffle.partitions")

# Set a config value (runtime-settable ones only; pool/session sizing -> %%configure)
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

# Dump everything
all_conf: list[tuple[str, str]] = sc.getConf().getAll()
```

### Rich output

```python
display(df)            # Synapse interactive grid + chart builder (NOT df.display())
display(df, summary=True)
df.show(20, truncate=False)        # plain text, all columns full width
df.printSchema()                   # tree view of the schema
df.explain(mode="formatted")       # physical/logical plan

displayHTML("<h3>Custom HTML</h3>")  # render arbitrary HTML
```

> 💡 `display()` is a Synapse builtin (a global function), not a DataFrame
> method. It also renders matplotlib figures and pandas frames.

> ⚠️ `display()` and `.show()` are **actions** — they trigger computation.
> Calling them mid-pipeline on a huge frame re-runs the lineage.

---

## 2. Magic commands

Magics configure cells or switch language. A `%%`-magic must be the **first
line** of its cell.

| Magic | Purpose |
| --- | --- |
| `%%pyspark` | Run cell as Python (default for a Python notebook). |
| `%%spark` | Run cell as **Scala**. |
| `%%sql` | Run cell as **Spark SQL** (renders a result grid). |
| `%%sparkr` | Run cell as **R**. |
| `%%csharp` | Run cell as **.NET Spark (C#)**. |
| `%%configure` | Session sizing / Spark conf. **Must be the first cell.** |
| `%run /path/nb` | Inline-execute another notebook in the **same** session. |
| `%pip install pkg` | Session-scoped pip install. |
| `%conda install pkg` | Session-scoped conda install. |
| `%%html` | Render the cell body as HTML. |
| `%lsmagic` | List all available magics. |

### Cross-language interop via temp views

All languages share one Spark session, so pass data through a **temp view**,
not variables:

```python
# Python cell
df.createOrReplaceTempView("staged")
```
```sql
-- %%sql cell — sees the same view
SELECT region, COUNT(*) FROM staged GROUP BY region
```
```scala
// %%spark cell
val scalaDf = spark.table("staged")
```

### `%%configure` — size the session

Must be the **first executed cell**; re-running it restarts the session.

```python
%%configure -f
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 5,
    "conf": {
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.minExecutors": "2",
        "spark.dynamicAllocation.maxExecutors": "10",
        "spark.sql.shuffle.partitions": "200"
    }
}
```

### `%run` vs `mssparkutils.notebook.run`

| | `%run /Shared/nb` | `mssparkutils.notebook.run("nb", 90, {...})` |
| --- | --- | --- |
| Session | **Same** session/namespace | **New** child session |
| Sharing | Functions/vars/views shared inline | Only the string `exit()` value comes back |
| Params | `%run nb {"p": 1}` | 3rd arg `arguments` map |
| Use for | Pulling in a shared library of helpers | Orchestrating an isolated child unit |

> 📌 This repo's `notebooks/lgr_child.ipynb` is a `%run` target: drop
> `%run /Shared/lgr_child` at the top of a child to pull in logging helpers
> with zero install.

### Library management (session and pool scoped)

Install for the **current session only** (gone when the session ends) — run in
the first cell, before any Spark work:

```python
%pip install openpyxl==3.1.5 pandas        # from PyPI, this session
%pip install -r /synfs/<jobId>/mnt/requirements.txt   # from a mounted file
%conda install -c conda-forge geopandas    # conda channel (slower; pool restart)
%pip list                                  # what's installed
```

For **all sessions on a pool**, attach libraries at the pool level (Manage hub):

| Scope | Mechanism | Lifetime |
| --- | --- | --- |
| One session | `%pip` / `%conda` in the first cell | until the session ends |
| One pool | **Workspace packages** (upload `.whl`/`.tar.gz`, attach to pool) | until changed |
| One pool | **requirements.txt / environment.yml** on the pool's Packages tab | applied on pool start |
| One run | `sc.addPyFile("abfss://.../helpers.zip")` | that session |

```python
sc.addPyFile("abfss://code@acct.dfs.core.windows.net/helpers.zip")
import helpers                              # now importable on driver + executors
```

> ⚠️ Run `%pip`/`%conda` **before** the session does Spark work. Installing
> after the session is warm can force a restart and lose your variables.

---

## 3. mssparkutils notebookutils SDK

The Synapse "Swiss-army knife". Import it explicitly (current runtimes):

```python
from notebookutils import mssparkutils      # current, recommended
# older runtimes also expose a bare `mssparkutils` global
```

> 💡 For local IDE hints/compilation install the stub: `pip install
> dummy-notebookutils` (no-op at runtime, real types for your editor).

### 3.1 File system — `mssparkutils.fs`

Works across ADLS Gen2 (`abfss://`), Blob (`wasbs://`), the local driver FS
(`file:/`), and mount points (`/synfs/...`). Verbatim signatures:

```text
cp(from: str, to: str, recurse: bool = False) -> bool
mv(src: str, dest: str, create_path: bool = False, overwrite: bool = False) -> bool
ls(dir: str) -> list[FileInfo]
mkdirs(dir: str) -> bool
put(file: str, contents: str, overwrite: bool = False) -> bool
head(file: str, maxBytes: int = 1024 * 100) -> str
append(file: str, content: str, createFileIfNotExists: bool) -> bool
rm(dir: str, recurse: bool = False) -> bool
fastcp(from: str, to: str, recurse: bool = True) -> bool   # Spark 3.3/3.4 only
exists(path: str) -> bool
```

```python
from notebookutils import mssparkutils

ROOT: str = "abfss://data@acct.dfs.core.windows.net"

# List + inspect file properties
for f in mssparkutils.fs.ls(f"{ROOT}/raw"):
    print(f.name, f.isDir, f.isFile, f.path, f.size, f.modifyTime)

mssparkutils.fs.mkdirs(f"{ROOT}/staging/2026")
mssparkutils.fs.cp(f"{ROOT}/raw/a.parquet", f"{ROOT}/staging/a.parquet")
mssparkutils.fs.cp(f"{ROOT}/raw", f"{ROOT}/staging", recurse=True)
mssparkutils.fs.fastcp(f"{ROOT}/big", f"{ROOT}/big_copy", recurse=True)  # large data
mssparkutils.fs.mv(f"{ROOT}/staging/a.parquet", f"{ROOT}/curated/a.parquet", create_path=True)

# Tiny text IO (great for manifests / _SUCCESS markers / JSON sidecars)
mssparkutils.fs.put(f"{ROOT}/curated/_MANIFEST.json", '{"rows": 1024}', overwrite=True)
text: str = mssparkutils.fs.head(f"{ROOT}/curated/_MANIFEST.json", 4096)
mssparkutils.fs.append(f"{ROOT}/log.txt", "run finished\n", True)

mssparkutils.fs.rm(f"{ROOT}/staging", recurse=True)
```

> ⚠️ `put`/`append` have **no atomicity** guarantee and don't support
> concurrent writes to the same file. In an `append` loop, sleep ~0.5–1s
> between writes (the internal flush is async).

> ⚠️ Copying **to the local driver** needs the `file:` scheme:
> `mssparkutils.fs.cp("abfss://.../x.xlsx", "file:/tmp/x.xlsx")`. pandas /
> `zipfile` / `open()` read the driver FS, not `abfss://` directly. (This is
> exactly what `tools/xlsx_repair` and `tools/db_search` rely on.)

### 3.2 Mounting storage — `mssparkutils.fs`

Attach remote storage to a POSIX-like path on every node.

```python
mssparkutils.fs.mount(
    "abfss://data@acct.dfs.core.windows.net",
    "/mydata",                                   # mount point
    {"linkedService": "MyADLSLinkedService"},    # auth via linked service
)
local_path: str = mssparkutils.fs.getMountPath("/mydata")   # -> /synfs/<jobId>/mydata
print(mssparkutils.fs.mounts())                  # list active mounts
# open() / pandas can now read the mounted path:
import pandas as pd
pdf: pd.DataFrame = pd.read_csv(f"{local_path}/raw/file.csv")
mssparkutils.fs.unmount("/mydata")
```

### 3.3 Notebook chaining — `mssparkutils.notebook`

```text
run(path: str, timeoutSeconds: int, arguments: dict) -> str   # returns exit value (string)
exit(value: str) -> None
runMultiple(notebooks: list | dict) -> dict                   # Spark 3.3/3.4 only
```

```python
# Run one child and capture its (string) exit value
result: str = mssparkutils.notebook.run("folder/Child1", 600, {"load_date": "2026-06-08"})

# Exit THIS notebook with a value (string only -> JSON-encode structured data)
import json
mssparkutils.notebook.exit(json.dumps({"status": "ok", "rows": 1024}))
```

**`runMultiple` with a DAG** (parallel + dependencies, in-session):

```python
DAG: dict = {
    "activities": [
        {"name": "extract", "path": "nb/Extract",
         "timeoutPerCellInSeconds": 90, "args": {"date": "2026-06-08"}},
        {"name": "transform", "path": "nb/Transform",
         "timeoutPerCellInSeconds": 120, "args": {"date": "2026-06-08"},
         "retry": 1, "retryIntervalInSeconds": 10,
         "dependencies": ["extract"]},      # waits for 'extract'
    ]
}
results: dict = mssparkutils.notebook.runMultiple(DAG)
```

> 📌 `exit()` semantics differ by context: **interactive** → throws to stop
> remaining cells, session stays alive; **in a pipeline** → returns the value
> and ends the run; **inside `run()`** → stops the child, parent continues.

### 3.4 Credentials and secrets — `mssparkutils.credentials`

```text
getSecret(akvName: str, secret: str, linkedService: str) -> str   # workspace MSI
getSecret(akvName: str, secret: str) -> str                        # user creds
getSecretWithLS(linkedService: str, secret: str) -> str
getConnectionStringOrCreds(linkedService: str) -> str
getFullConnectionString(linkedService: str) -> str
getPropertiesAll(linkedService: str) -> str
getToken(audience: str, name: str = "") -> str
isValidToken(token: str) -> bool
```

```python
pwd: str = mssparkutils.credentials.getSecret("my-keyvault", "sql-password")
sas: str = mssparkutils.credentials.getConnectionStringOrCreds("MyBlobLinkedService")
tok: str = mssparkutils.credentials.getToken("Storage")   # AAD token for a resource
```

**`getToken` audiences:**

| Resource | Literal |
| --- | --- |
| Azure Storage | `Storage` |
| Azure Key Vault | `Vault` |
| Azure Management | `AzureManagement` |
| Dedicated/Serverless SQL | `DW` |
| Azure Synapse | `Synapse` |
| Azure Data Factory | `ADF` |
| Azure Data Explorer | `AzureDataExplorer` |
| MySQL/MariaDB/PostgreSQL | `AzureOSSDB` |

### 3.5 Environment + runtime context

```python
mssparkutils.env.getUserName()        # current user
mssparkutils.env.getUserId()
mssparkutils.env.getJobId()
mssparkutils.env.getWorkspaceName()   # == workspace MSI name
mssparkutils.env.getPoolName()        # Spark pool
mssparkutils.env.getClusterId()

ctx = mssparkutils.runtime.context    # dict-like
notebook_name: str = ctx["currentNotebookName"]   # works interactive + pipeline
# In pipeline mode also: pipeline run id + notebook activity run id
#   (empty strings when run interactively)
```

> 📌 `mssparkutils.session.stop()` ends the interactive session from code and
> frees the pool — cleaner than the Stop button. Never use `sys.exit()`; it
> kills the interpreter but leaves Spark holding resources.

---

## 4. Connecting to storage and data stores

### 4.1 Path schemes and auth

```text
abfss://<container>@<account>.dfs.core.windows.net/<path>     # ADLS Gen2 (preferred)
wasbs://<container>@<account>.blob.core.windows.net/<path>    # Blob
/synfs/<jobId>/<mount>/<path>                                 # mounted storage (POSIX)
file:/tmp/...                                                 # local driver FS
```

| Auth mode | How |
| --- | --- |
| **Entra passthrough** | Default in notebooks — your identity needs *Storage Blob Data Contributor*. |
| **Workspace MSI** | Default in pipelines — grant the workspace identity the same role. |
| **Linked service** | `mssparkutils.credentials.getConnectionStringOrCreds(ls)`. |
| **Account key / SAS** | `spark.conf.set("fs.azure.account.key.<acct>.dfs.core.windows.net", key)` — avoid; prefer Key Vault. |
| **Service principal** | OAuth confs `fs.azure.account.oauth2.client.{id,secret,endpoint}`. |

```python
# SAS for a Blob account via a linked service (no keys in code)
acct, container = "acct", "data"
sas: str = mssparkutils.credentials.getConnectionStringOrCreds("MyBlobLinkedService")
spark.conf.set(f"fs.azure.sas.{container}.{acct}.blob.core.windows.net", sas)
wasbs: str = f"wasbs://{container}@{acct}.blob.core.windows.net/path"
```

### 4.2 Dedicated / Serverless SQL pool connector

```python
# Read a dedicated SQL pool table straight into Spark (token auth, fast COPY path)
df: DataFrame = spark.read.synapsesql("MyDedicatedPool.dbo.Orders")

# Write back (CREATE/append). Needs the Synapse SQL connector on the pool.
(df.write
   .mode("overwrite")
   .synapsesql("MyDedicatedPool.dbo.OrdersCurated"))
```

> 📌 `synapsesql` uses your AAD token + the pool's staging area; the Spark↔SQL
> exchange goes through storage, so the workspace identity needs storage
> access too.

### 4.3 Generic JDBC (Azure SQL DB, Postgres, MySQL, ...)

```python
jdbc_url: str = "jdbc:sqlserver://srv.database.windows.net:1433;database=appdb"
pwd: str = mssparkutils.credentials.getSecret("my-keyvault", "sql-password")

df: DataFrame = (spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "(SELECT * FROM dbo.Orders WHERE region='EU') q")  # pushdown
    .option("user", "appuser")
    .option("password", pwd)
    .option("numPartitions", 8)              # parallel reads...
    .option("partitionColumn", "order_id")   # ...need a numeric column + bounds
    .option("lowerBound", 1).option("upperBound", 1_000_000)
    .load())

(df.write.format("jdbc")
    .option("url", jdbc_url).option("dbtable", "dbo.OrdersOut")
    .option("user", "appuser").option("password", pwd)
    .option("batchsize", 10_000)
    .mode("append").save())
```

### 4.4 Streaming sources (Event Hubs / Kafka) — see [§15](#15-structured-streaming).

---

## 5. Reading and writing DataFrames

### 5.1 Read

```python
# Format-specific shortcuts
df: DataFrame = spark.read.parquet(f"{ROOT}/raw/orders")          # parquet
df = spark.read.format("delta").load(f"{ROOT}/delta/orders")      # delta by path
df = spark.read.orc(path); df = spark.read.json(path)

# CSV with the common options
df = (spark.read
    .option("header", True)
    .option("inferSchema", False)     # inferSchema=True costs an extra pass; prefer a schema
    .option("sep", ",")
    .option("nullValue", "")
    .option("mode", "PERMISSIVE")     # PERMISSIVE | DROPMALFORMED | FAILFAST
    .option("multiLine", False)
    .schema(schema)                   # see §6
    .csv(f"{ROOT}/raw/orders.csv"))

# Read many files / a whole folder / globs / partition discovery
df = spark.read.parquet(f"{ROOT}/raw/orders/*/*.parquet")
df = spark.read.option("recursiveFileLookup", "true").parquet(f"{ROOT}/raw")
df = spark.read.option("basePath", f"{ROOT}/raw").parquet(f"{ROOT}/raw/dt=2026-06-08")
```

| Read option | Meaning |
| --- | --- |
| `header` | First row is column names (CSV). |
| `inferSchema` | Sniff types (extra pass — avoid on big data). |
| `mode` | `PERMISSIVE` (nulls bad rows), `DROPMALFORMED`, `FAILFAST`. |
| `mergeSchema` | Union differing parquet/delta schemas across files. |
| `pathGlobFilter` | e.g. `"*.parquet"`. |
| `recursiveFileLookup` | Recurse subfolders, ignore partitioning. |
| `multiLine` | JSON/CSV records spanning lines. |

### 5.2 Write

```python
(df.write
    .format("delta")                 # or parquet / csv / json / orc
    .mode("overwrite")               # overwrite | append | ignore | error(default) | errorifexists
    .partitionBy("region", "dt")     # physical partition folders
    .option("overwriteSchema", "true")
    .save(f"{ROOT}/delta/orders"))

# Managed/external catalog table
df.write.mode("overwrite").saveAsTable("curated.orders")               # managed (lake db)
(df.write.mode("overwrite").option("path", f"{ROOT}/delta/orders")
   .saveAsTable("curated.orders"))                                     # external (path-backed)
```

| Write mode | Behaviour if target exists |
| --- | --- |
| `overwrite` | Replace data (whole table or matching partitions). |
| `append` | Add rows. |
| `ignore` | Skip the write silently. |
| `error` / `errorifexists` | **Default.** Throw. |

```python
# Control output file count (avoid the small-files problem)
df.coalesce(1).write.mode("overwrite").parquet(path)   # 1 file (no shuffle, narrowing only)
df.repartition(8).write.parquet(path)                  # 8 files (full shuffle)
df.repartition("region").write.partitionBy("region").parquet(path)  # 1 file per region

# Dynamic partition overwrite — replace only the partitions present in df
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
df.write.mode("overwrite").partitionBy("dt").format("delta").save(path)
```

### 5.3 Spark catalog / Lake database

```python
spark.catalog.listDatabases()
spark.catalog.listTables("curated")
spark.catalog.tableExists("curated.orders")
spark.catalog.listColumns("curated.orders")
spark.sql("CREATE DATABASE IF NOT EXISTS curated")
spark.catalog.setCurrentDatabase("curated")
spark.catalog.refreshTable("curated.orders")     # after external writes
df = spark.table("curated.orders")               # read a catalog table
```

> 📌 `tools/db.py` and `tools/db_search.py` in this repo fan out over
> `spark.catalog.listDatabases()` / `listTables()` to scan an entire Lake
> database — see them for a worked concurrency pattern.

---

## 6. Schema and data types

```python
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, DoubleType,
    FloatType, BooleanType, DateType, TimestampType, DecimalType,
    ArrayType, MapType, BinaryType, ByteType, ShortType,
)

schema: StructType = StructType([
    StructField("order_id", LongType(), nullable=False),
    StructField("amount", DecimalType(18, 2), True),
    StructField("created", TimestampType(), True),
    StructField("tags", ArrayType(StringType()), True),
    StructField("attrs", MapType(StringType(), StringType()), True),
    StructField("customer", StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
    ])),
])

df: DataFrame = spark.read.schema(schema).json(path)

# DDL-string schema (terser)
df = spark.read.schema("order_id BIGINT, amount DECIMAL(18,2), created TIMESTAMP").csv(path)

# Introspect
df.schema                       # StructType object
df.dtypes                       # [('order_id', 'bigint'), ...]
df.columns                      # ['order_id', ...]
df.schema["amount"].dataType    # DecimalType(18,2)
```

| Spark type | Python / SQL | Notes |
| --- | --- | --- |
| `StringType` | `str` / `STRING` | |
| `IntegerType` / `LongType` | `int` / `INT`,`BIGINT` | Long for ids/counts. |
| `DoubleType` / `FloatType` | `float` / `DOUBLE` | |
| `DecimalType(p,s)` | `Decimal` / `DECIMAL(p,s)` | Money — avoid float. |
| `BooleanType` | `bool` / `BOOLEAN` | |
| `DateType` | `date` / `DATE` | |
| `TimestampType` | `datetime` / `TIMESTAMP` | Stored UTC; see tz gotcha. |
| `ArrayType(t)` | `list` / `ARRAY<t>` | |
| `MapType(k,v)` | `dict` / `MAP<k,v>` | |
| `StructType([...])` | `Row`/`dict` / `STRUCT<...>` | Nested records. |

```python
# Cast columns
df = df.withColumn("amount", F.col("amount").cast("decimal(18,2)"))
df = df.withColumn("created", F.col("created").cast(TimestampType()))
```

---

## 7. DataFrame transformations

Transformations are **lazy** (build a plan); **actions** run it.

```python
# --- create ---
df = spark.range(0, 10, 1)                                  # id column 0..9
df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
df = spark.createDataFrame(pdf)                             # from pandas
rows: list[Row] = [Row(id=1, v="a")]
df = spark.createDataFrame(rows, schema)

# --- select / project ---
df.select("id", "amount")
df.select(F.col("amount"), (F.col("amount") * 1.2).alias("gross"))
df.selectExpr("id", "amount * 1.2 AS gross")               # SQL-string select
df.drop("debug_col", "tmp")

# --- filter ---
df.filter(F.col("amount") > 100)
df.where("region = 'EU' AND amount > 100")                 # where == filter
df.filter(F.col("region").isin("EU", "US"))
df.filter(F.col("name").like("A%") | F.col("name").rlike("^[0-9]"))
df.filter(F.col("created").between("2026-01-01", "2026-06-30"))

# --- add / rename / conditional columns ---
df = df.withColumn("gross", F.col("amount") * F.lit(1.2))
df = df.withColumnRenamed("amount", "net_amount")
df = df.withColumns({"a": F.lit(1), "b": F.lit(2)})        # Spark 3.3+
df = df.withColumn("tier", F.when(F.col("net_amount") > 1000, "gold")
                            .when(F.col("net_amount") > 100, "silver")
                            .otherwise("bronze"))

# --- sort / dedup / limit ---
df.orderBy(F.col("amount").desc(), F.col("id").asc())
df.distinct()
df.dropDuplicates(["order_id"])                            # dedup on a subset
df.limit(100)

# --- nulls ---
df.na.drop()                                               # drop any-null rows
df.na.drop(subset=["order_id"])
df.na.fill({"amount": 0.0, "region": "NA"})
df.withColumn("region", F.coalesce(F.col("region"), F.lit("NA")))

# --- set ops ---
df_a.union(df_b)                 # by position (use unionByName for safety)
df_a.unionByName(df_b, allowMissingColumns=True)
df_a.intersect(df_b); df_a.exceptAll(df_b)

# --- reshape ---
df.repartition(16); df.coalesce(1)
df.cache(); df.persist(); df.unpersist()
```

**Actions** (trigger execution):

```python
df.count()                       # number of rows (full scan — see gotchas)
df.collect()                     # list[Row] to the driver (memory!)
df.take(5); df.head(5); df.first()
df.show(); display(df)
pdf: "pandas.DataFrame" = df.toPandas()    # to driver as pandas (Arrow speeds this up)
df.write...                      # any write
df.foreach(lambda row: ...)      # per-row side effect on executors
```

### RDDs (legacy — prefer DataFrames)

The low-level API. Use only for unstructured data or fine-grained control;
DataFrames are optimized by Catalyst and almost always faster.

```python
rdd = sc.parallelize([1, 2, 3, 4])
doubled: list[int] = rdd.map(lambda x: x * 2).filter(lambda x: x > 4).collect()   # [6, 8]
word_count = (sc.textFile("abfss://.../file.txt")
                .flatMap(lambda line: line.split())
                .map(lambda w: (w, 1))
                .reduceByKey(lambda a, b: a + b))

rows_rdd = df.rdd                            # DataFrame -> RDD[Row] (escape hatch)
df2 = spark.createDataFrame(rows_rdd, schema)   # RDD -> DataFrame (back to fast path)
```

> ⚠️ RDD code is opaque to Catalyst — no predicate pushdown, no AQE. Reach for
> it last, and convert back to a DataFrame as soon as you can.

---

## 8. Column functions cookbook

`from pyspark.sql import functions as F` — the workhorse module.

### Literals, columns, conditionals

```python
F.col("x"); F.column("x"); df["x"]
F.lit(5); F.lit(None)
F.when(cond, a).when(cond2, b).otherwise(c)
F.expr("amount * 1.2")                 # arbitrary SQL expression as a Column
F.coalesce("a", "b", F.lit(0))
F.greatest("a", "b"); F.least("a", "b")
F.nullif("a", "b"); F.nvl("a", F.lit(0))
```

### Strings

```python
F.concat(F.col("a"), F.lit("-"), F.col("b"))
F.concat_ws("-", "a", "b", "c")
F.upper("s"); F.lower("s"); F.initcap("s"); F.trim("s"); F.ltrim("s"); F.rtrim("s")
F.length("s"); F.substring("s", 1, 4); F.left("s", 3); F.right("s", 3)
F.lpad("s", 8, "0"); F.rpad("s", 8, " ")
F.split("csv", ",")                    # -> array
F.regexp_replace("s", r"\s+", "_")
F.regexp_extract("s", r"(\d+)", 1)
F.translate("s", "abc", "xyz")
F.instr("s", "needle"); F.locate("needle", "s")
F.format_string("%s=%d", "k", "v")
```

### Numbers and math

```python
F.round("x", 2); F.bround("x", 2); F.ceil("x"); F.floor("x")
F.abs("x"); F.sqrt("x"); F.pow("x", 2); F.exp("x"); F.log("x"); F.log10("x")
F.greatest(...); F.least(...)
(F.col("x") % 3); (F.col("x").bitwiseAND(F.lit(1)))
F.rand(seed=42); F.randn(seed=42)
```

### Dates and timestamps

```python
F.current_date(); F.current_timestamp(); F.now()
F.to_date("s", "yyyy-MM-dd"); F.to_timestamp("s", "yyyy-MM-dd HH:mm:ss")
F.date_format("ts", "yyyy-MM-dd")
F.year("d"); F.month("d"); F.dayofmonth("d"); F.dayofweek("d"); F.weekofyear("d")
F.hour("ts"); F.minute("ts"); F.second("ts")
F.date_add("d", 7); F.date_sub("d", 7); F.add_months("d", 1)
F.datediff("d2", "d1"); F.months_between("d2", "d1")
F.date_trunc("month", "ts"); F.trunc("d", "MM")
F.last_day("d"); F.next_day("d", "Mon")
F.unix_timestamp("ts"); F.from_unixtime("epoch")
F.from_utc_timestamp("ts", "America/Toronto"); F.to_utc_timestamp("ts", "America/Toronto")
```

### Arrays, maps, structs, JSON

```python
F.array("a", "b"); F.array_contains("arr", "x"); F.size("arr")
F.explode("arr"); F.explode_outer("arr"); F.posexplode("arr")
F.array_distinct("arr"); F.array_union("a", "b"); F.array_intersect("a", "b")
F.sort_array("arr"); F.array_min("arr"); F.array_max("arr"); F.flatten("arr_of_arr")
F.slice("arr", 1, 3); F.element_at("arr", 1)

F.struct("a", "b").alias("s"); F.col("s.a")               # build / access struct
F.map_keys("m"); F.map_values("m"); F.element_at("m", "key")
F.create_map(F.lit("k"), F.col("v"))

# JSON
F.from_json("json_str", schema)                            # parse string -> struct
F.to_json(F.struct("a", "b"))                              # struct -> string
F.get_json_object("json_str", "$.field")
F.json_tuple("json_str", "f1", "f2")
F.schema_of_json('{"a":1}')

# explode a map/array into rows
df.select("id", F.explode("items").alias("item"))
```

### Hashing, ids, misc

```python
F.monotonically_increasing_id()
F.md5("s"); F.sha2("s", 256); F.hash("a", "b"); F.xxhash64("a")
F.input_file_name()                                        # source file per row
F.spark_partition_id()
```

---

## 9. Aggregations and grouping

```python
# Whole-frame aggregates
df.agg(F.count("*").alias("n"),
       F.sum("amount").alias("total"),
       F.avg("amount").alias("mean"),
       F.min("amount"), F.max("amount"),
       F.countDistinct("customer_id").alias("customers"),
       F.approx_count_distinct("customer_id", 0.05).alias("approx_customers"),
       F.stddev("amount"), F.expr("percentile_approx(amount, 0.5)").alias("median"))

# Group-by
(df.groupBy("region", "tier")
   .agg(F.sum("amount").alias("total"),
        F.count("*").alias("orders"),
        F.collect_list("order_id").alias("ids"),
        F.collect_set("customer_id").alias("uniq_customers")))

# Shorthand single-aggregate group-bys
df.groupBy("region").count()
df.groupBy("region").sum("amount")
df.groupBy("region").agg({"amount": "sum", "order_id": "count"})

# Pivot (long -> wide)
(df.groupBy("region").pivot("tier", ["gold", "silver", "bronze"]).sum("amount"))

# Unpivot (wide -> long) via stack
df.selectExpr("region", "stack(2, 'gold', gold, 'silver', silver) AS (tier, amount)")

# Rollup / cube (subtotals + grand total)
df.rollup("region", "tier").agg(F.sum("amount"))
df.cube("region", "tier").agg(F.sum("amount"))
```

| Aggregate | Use |
| --- | --- |
| `count("*")` / `count("c")` | rows / non-null in c |
| `countDistinct` / `approx_count_distinct` | exact / fast-approx cardinality |
| `sum`,`avg`,`min`,`max` | basic |
| `collect_list`,`collect_set` | gather values into an array |
| `first`,`last` | with `ignorenulls=True` |
| `percentile_approx(c, 0.5)` | median / quantiles |
| `stddev`,`variance`,`skewness`,`kurtosis` | stats |

---

## 10. Joins

```python
joined: DataFrame = orders.join(customers, on="customer_id", how="inner")

# Different key names
orders.join(customers, orders["cid"] == customers["id"], "left")

# Multiple keys (list of shared names avoids duplicate columns)
orders.join(customers, on=["customer_id", "region"], how="inner")

# Compound condition
orders.join(rates, (orders["ccy"] == rates["ccy"]) &
                   (orders["dt"] == rates["dt"]), "left")
```

| `how` | Keeps |
| --- | --- |
| `inner` | matches only |
| `left` / `left_outer` | all left + matched right |
| `right` / `right_outer` | all right + matched left |
| `outer` / `full` | everything |
| `left_semi` | left rows that **have** a match (no right cols) |
| `left_anti` | left rows with **no** match (great for "missing") |
| `cross` | Cartesian product |

```python
# Broadcast the small side to skip the shuffle (huge speedup for star joins)
from pyspark.sql.functions import broadcast
fact.join(broadcast(dim), "dim_id", "left")

# Anti-join: rows in A not in B
new_records = today.join(yesterday, "id", "left_anti")
```

> ⚠️ After a join on differently-named keys, both key columns survive and
> selecting `"id"` is ambiguous. Join on a **list of shared names**, or
> `.drop(customers["id"])`, or alias frames first.

> 💡 Spark auto-broadcasts tables under
> `spark.sql.autoBroadcastJoinThreshold` (default 10 MB). Bump it or wrap the
> small side in `broadcast()` to force it; set to `-1` to disable.

---

## 11. Window functions

```python
from pyspark.sql import Window, WindowSpec

w: WindowSpec = Window.partitionBy("customer_id").orderBy(F.col("created").desc())

df = (df
    .withColumn("rn", F.row_number().over(w))           # 1,2,3 within partition
    .withColumn("rank", F.rank().over(w))               # 1,2,2,4 (gaps)
    .withColumn("drank", F.dense_rank().over(w))        # 1,2,2,3 (no gaps)
    .withColumn("pct", F.percent_rank().over(w))
    .withColumn("ntile", F.ntile(4).over(w))            # quartiles
    .withColumn("prev_amt", F.lag("amount", 1).over(w))
    .withColumn("next_amt", F.lead("amount", 1).over(w)))

# Keep only the latest row per customer (classic dedup)
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# Running / rolling aggregates with a frame
w_run = Window.partitionBy("customer_id").orderBy("created") \
              .rowsBetween(Window.unboundedPreceding, Window.currentRow)
df = df.withColumn("running_total", F.sum("amount").over(w_run))

# Range frame (e.g. trailing 7 numeric units), and unbounded both ways
w_all = Window.partitionBy("region").orderBy("amount") \
              .rangeBetween(Window.unboundedPreceding, Window.unboundedFollowing)
df = df.withColumn("region_total", F.sum("amount").over(w_all))
```

| Frame bound | Meaning |
| --- | --- |
| `Window.unboundedPreceding` | start of partition |
| `Window.currentRow` | current row |
| `Window.unboundedFollowing` | end of partition |
| `.rowsBetween(a, b)` | by **row offset** |
| `.rangeBetween(a, b)` | by **value range** of the orderBy col |

> ⚠️ A window with `orderBy` but no explicit frame defaults to
> `rangeBetween(unboundedPreceding, currentRow)` — fine for running sums,
> surprising for others. Be explicit.

---

## 12. UDFs and pandas UDFs

Prefer built-in `F.*` functions (they stay in the JVM and optimize). Reach for
UDFs only when no built-in fits.

```python
from pyspark.sql.functions import udf, pandas_udf
from pyspark.sql.types import StringType
import pandas as pd

# --- plain Python UDF (slow: per-row, serialized) ---
@udf(returnType=StringType())
def mask(s: str | None) -> str | None:
    return None if s is None else s[:2] + "***"

df = df.withColumn("masked", mask(F.col("email")))

# --- pandas/vectorized UDF (fast: Arrow batches) ---
@pandas_udf(StringType())
def upper_v(col: pd.Series) -> pd.Series:
    return col.str.upper()

df = df.withColumn("up", upper_v(F.col("name")))

# --- pandas UDF that returns a scalar aggregate ---
@pandas_udf("double")
def mean_v(col: pd.Series) -> float:
    return col.mean()

df.groupBy("region").agg(mean_v(F.col("amount")).alias("avg_amount"))

# --- applyInPandas: whole-group as a pandas DataFrame ---
def normalize(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf["z"] = (pdf["amount"] - pdf["amount"].mean()) / pdf["amount"].std()
    return pdf

out_schema = "customer_id long, amount double, z double"
df.groupBy("customer_id").applyInPandas(normalize, schema=out_schema)

# --- register a UDF for use in Spark SQL ---
spark.udf.register("mask_sql", mask)
spark.sql("SELECT mask_sql(email) FROM staged")
```

> ⚠️ Python UDFs are a black box to Catalyst (no predicate pushdown) and
> serialize every row across the JVM↔Python boundary. Vectorized
> `pandas_udf` is often **10–100×** faster. Built-ins beat both.

---

## 13. Spark SQL

```python
df.createOrReplaceTempView("staged")            # session-scoped
df.createGlobalTempView("g")                    # cross-session: global_temp.g

result: DataFrame = spark.sql("""
    WITH ranked AS (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY customer_id
                                  ORDER BY created DESC) AS rn
        FROM staged
        WHERE region = 'EU'
    )
    SELECT customer_id, amount FROM ranked WHERE rn = 1
""")

# Parameterized (Spark 3.4+) — avoids string interpolation injection
spark.sql("SELECT * FROM staged WHERE region = {r}", r="EU")
```

```sql
-- %%sql cell. Everything below is plain Spark SQL.
CREATE TABLE IF NOT EXISTS curated.orders USING DELTA AS SELECT * FROM staged;
INSERT INTO curated.orders SELECT * FROM staged WHERE dt = '2026-06-08';
MERGE INTO curated.orders t USING staged s ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *;
DESCRIBE EXTENDED curated.orders;
SHOW PARTITIONS curated.orders;
```

> 💡 Use `spark.sql(...)` to return a DataFrame you keep chaining; use the
> `%%sql` magic for ad-hoc exploration with the rendered grid.

---

## 14. Delta Lake

The default table format in Synapse. ACID, time travel, upserts, schema
evolution.

### 14.1 Create / append / overwrite

```python
(df.write.format("delta").mode("overwrite")
   .partitionBy("dt").save(f"{ROOT}/delta/orders"))
df.write.format("delta").mode("append").saveAsTable("curated.orders")
```

### 14.2 MERGE (upsert), UPDATE, DELETE

```python
from delta.tables import DeltaTable

dt: DeltaTable = DeltaTable.forPath(spark, f"{ROOT}/delta/orders")
# or: DeltaTable.forName(spark, "curated.orders")

(dt.alias("t")
   .merge(source=updates.alias("s"), condition="t.order_id = s.order_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .whenMatchedDelete(condition="s.is_deleted = true")   # optional clause
   .execute())

dt.update(condition="region = 'EU'", set={"tier": F.lit("gold")})
dt.delete(condition="amount <= 0")
```

### 14.3 Time travel and history

```python
df_v3 = spark.read.format("delta").option("versionAsOf", 3).load(path)
df_ts = spark.read.format("delta").option("timestampAsOf", "2026-06-01").load(path)

dt.history(10).select("version", "timestamp", "operation", "operationMetrics").show()
# SQL: RESTORE TABLE curated.orders TO VERSION AS OF 3;
```

> 📌 **Free write metrics, no `count()`.** Delta records row counts on every
> write — read them instead of an expensive scan:
> ```python
> last = dt.history(1).select("operationMetrics").first()[0]
> rows_written = int(last.get("numOutputRows", 0))
> ```

### 14.4 Maintenance: OPTIMIZE, Z-ORDER, VACUUM

```python
spark.sql(f"OPTIMIZE delta.`{path}`")                          # compact small files
spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY (customer_id)")  # co-locate by column
spark.sql(f"VACUUM delta.`{path}` RETAIN 168 HOURS")           # GC old files (>=7d default)
dt.optimize().executeCompaction()
dt.vacuum(168)
```

### 14.5 Schema evolution

```python
df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)     # add cols
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)  # replace
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")            # MERGE evolves
```

### 14.6 Change Data Feed (CDF)

```python
spark.sql(f"ALTER TABLE curated.orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

changes = (spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)              # or startingTimestamp
    .table("curated.orders"))
# adds _change_type (insert/update_preimage/update_postimage/delete), _commit_version, _commit_timestamp
```

> ⚠️ `VACUUM` permanently deletes files older than the retention window —
> **breaks time travel** to versions whose files were removed. Don't lower
> retention below your time-travel needs.

---

## 15. Structured Streaming

```python
# Read a stream (Event Hubs via Kafka API shown; also rate/socket/file/delta)
stream: DataFrame = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "ns.servicebus.windows.net:9093")
    .option("subscribe", "events")
    .option("startingOffsets", "latest")
    .load())

parsed = stream.select(
    F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*")

# Windowed aggregation with watermark (handles late data)
agg = (parsed
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "5 minutes"), "region")
    .agg(F.count("*").alias("n")))

# Write the stream (checkpoint is mandatory for exactly-once)
query = (agg.writeStream
    .format("delta")
    .outputMode("append")                  # append | update | complete
    .option("checkpointLocation", f"{ROOT}/_chk/agg")
    .trigger(processingTime="1 minute")    # or availableNow=True / once=True
    .start(f"{ROOT}/delta/agg"))

# Arbitrary per-microbatch logic (e.g. MERGE into Delta)
def upsert(batch_df: DataFrame, batch_id: int) -> None:
    (DeltaTable.forName(spark, "curated.live")
       .alias("t").merge(batch_df.alias("s"), "t.id = s.id")
       .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

q2 = (parsed.writeStream.foreachBatch(upsert)
      .option("checkpointLocation", f"{ROOT}/_chk/live").start())

query.awaitTermination()
```

| Output mode | Emits |
| --- | --- |
| `append` | only new rows (needs watermark for aggregates) |
| `update` | rows whose aggregate changed |
| `complete` | the whole result table each trigger |

| Trigger | Behaviour |
| --- | --- |
| `processingTime="1 minute"` | micro-batch every interval |
| `availableNow=True` | process all available data, then stop (batch-like) |
| `once=True` | single batch (legacy; prefer availableNow) |

---

## 16. Performance and tuning

### Lazy evaluation — transformations vs actions

Transformations (`select`, `filter`, `join`, `withColumn`, `groupBy`) build a
plan and run **nothing**. Actions (`count`, `collect`, `show`, `write`,
`toPandas`) execute it. Chaining many transformations is free; each action
re-runs the lineage unless you `cache()`.

### Adaptive Query Execution (AQE) — on by default in Synapse

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")  # right-size shuffle parts
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")            # auto-split skewed keys
```

### Shuffle partitions

```python
# Default 200; too many tiny tasks on small data, too few on big data.
spark.conf.set("spark.sql.shuffle.partitions", "auto")   # let AQE decide, or a number
```

### Partition pruning and predicate pushdown

```python
# Filter on the PARTITION column -> only those folders are read (pruning)
df = spark.read.format("delta").load(path).filter("dt = '2026-06-08'")
# Filter on parquet/delta data columns -> pushed into the scan (pushdown)
df.filter("amount > 100").explain()       # look for PushedFilters in the plan
```

> ⚠️ Wrapping the partition column in a function (`F.year("dt") = 2026`,
> `cast`) **defeats pruning** — compare the bare column to a literal. (This is
> why `tools/db_search` compares the ingestion column bare with an exclusive
> `< end+1day` bound.)

### Caching and persistence

```python
from pyspark import StorageLevel
df.cache()                                   # = persist(MEMORY_AND_DISK)
df.persist(StorageLevel.MEMORY_ONLY)
df.persist(StorageLevel.DISK_ONLY)
df.unpersist()
df.count()                                   # materialize the cache once
```

| Level | Trade-off |
| --- | --- |
| `MEMORY_ONLY` | fastest; recomputes if it doesn't fit |
| `MEMORY_AND_DISK` | default for `cache()`; spills to disk |
| `DISK_ONLY` | survives memory pressure; slower |

### Broadcast joins, skew, salting

```python
fact.join(F.broadcast(small_dim), "k")       # skip shuffle for small side

# Salt a skewed key to spread a hot value across partitions
salted = fact.withColumn("salt", (F.rand() * 10).cast("int"))
dim_x  = dim.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(10)])))
salted.join(dim_x, ["k", "salt"])
```

### File sizing and the small-files problem

```python
# Too many small files kills read perf. Compact on write...
df.repartition(8).write.parquet(path)
# ...or after the fact (Delta):
spark.sql(f"OPTIMIZE delta.`{path}`")
```

### Arrow for `toPandas` / pandas UDFs

```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
pdf = df.toPandas()                          # now zero-copy columnar transfer
```

### Inspecting plans

```python
df.explain()                                 # physical plan
df.explain(mode="formatted")                 # readable, with stats
df.explain(mode="cost")                      # with size estimates
# Spark UI (Monitor hub in Synapse) shows stages, shuffle, skew, spill.
```

> 💡 `df.count()` scans the whole frame. To know "did anything match" use
> `df.limit(1).count() > 0` or `len(df.head(1)) > 0`. For row counts after a
> Delta write, read `operationMetrics` (§14.3) instead of counting.

---

## 17. Synapse pipelines and orchestration

Pipelines (the **Integrate** hub) sequence activities. The Spark side is the
**Notebook activity**; the rest is JSON you wire in Studio.

### 17.1 Parameters cell ↔ pipeline parameters

Tag exactly one cell with the `parameters` tag (Synapse injects pipeline values
by **replacing** this cell at runtime; the values here are dev defaults):

```python
# This cell is tagged: parameters
load_date: str = "2026-06-08"
log_table: str = "_meta.__pipeline_runlog"
pipeline_run_id: str = ""
```

### 17.2 Returning data to the pipeline

`mssparkutils.notebook.exit` takes a **string** — JSON-encode structured data:

```python
import json
mssparkutils.notebook.exit(json.dumps({"status": "ok", "rows": 1024, "target": "curated.orders"}))
```

Read it in a **downstream activity** expression:

```text
@activity('RunNotebook').output.status.Output.result.exitValue
@json(activity('RunNotebook').output.status.Output.result.exitValue).rows
```

### 17.3 Notebook activity JSON skeleton

```json
{
  "name": "RunNotebook",
  "type": "SynapseNotebook",
  "policy": { "timeout": "0.02:00:00", "retry": 1, "retryIntervalInSeconds": 30 },
  "typeProperties": {
    "notebook": { "referenceName": "MyNotebook", "type": "NotebookReference" },
    "sparkPool": { "referenceName": "myPool", "type": "BigDataPoolReference" },
    "parameters": {
      "load_date":       { "value": "@formatDateTime(pipeline().TriggerTime,'yyyy-MM-dd')", "type": "string" },
      "pipeline_run_id": { "value": "@pipeline().RunId", "type": "string" }
    }
  }
}
```

### 17.4 Control-flow activities

| Activity | Purpose |
| --- | --- |
| **ForEach** | Loop over an array; `isSequential` or parallel (`batchCount` ≤ 50). |
| **If Condition** | Branch on a boolean expression. |
| **Switch** | Multi-way branch on a string. |
| **Until** | Loop until a condition is true (has a timeout). |
| **Set/Append Variable** | Mutate pipeline variables. |
| **Lookup** | Read a row/rows from a dataset into the pipeline. |
| **Get Metadata** | File/folder existence, size, child items, last modified. |
| **Execute Pipeline** | Call a child pipeline. |
| **Wait** | Sleep N seconds. |
| **Fail** | Throw a custom error to fail the pipeline. |
| **Web / Webhook** | Call REST endpoints. |

```json
{
  "name": "ForEachTable", "type": "ForEach",
  "typeProperties": {
    "items": { "value": "@pipeline().parameters.tables", "type": "Expression" },
    "isSequential": false, "batchCount": 8,
    "activities": [ { "name": "Load", "type": "SynapseNotebook", "...": "..." } ]
  }
}
```

> 📌 Inside a `ForEach`, the current element is `@item()`. The whole point of
> this repo's `lgr` is to keep this JSON trivial: one Notebook activity drives
> a *list* of child notebooks from inside Spark, so you avoid a ForEach of
> notebook activities.

### 17.5 Passing data between activities

```text
@activity('Lookup1').output.firstRow.maxDate          # Lookup single row
@activity('Lookup1').output.value                     # Lookup rows array
@activity('GetMeta').output.exists                    # Get Metadata
@activity('RunNotebook').output.status.Output.result.exitValue
@variables('counter')      @parameters('env')         @item()
```

### 17.6 Activity dependency conditions

Activities chain via `dependsOn` with a condition — the coloured arrows on the
canvas. This is how you build success **and** failure paths.

| Condition | Next activity runs when the prior is... |
| --- | --- |
| `Succeeded` | successful (default green arrow) |
| `Failed` | failed (error-handling branch) |
| `Completed` | finished either way |
| `Skipped` | skipped (its own dependency wasn't met) |

```json
{
  "name": "OnFailureAlert", "type": "WebActivity",
  "dependsOn": [
    { "activity": "RunNotebook", "dependencyConditions": ["Failed"] }
  ],
  "typeProperties": { "method": "POST", "url": "https://hooks...", "body": "..." }
}
```

> 📌 Multiple `dependsOn` entries are **AND-ed**. Pipelines have no native
> OR-join — to continue after *either* of two branches, funnel through an
> `If`/`Switch` or an intermediate activity.

### 17.7 End-to-end pipeline (worked example)

A complete minimal pipeline: a parameter, a notebook activity that returns a
JSON exit value, and an `If` that branches on a field of it.

```json
{
  "name": "DailyLoad",
  "properties": {
    "parameters": { "load_date": { "type": "string", "defaultValue": "2026-06-08" } },
    "activities": [
      {
        "name": "RunNotebook", "type": "SynapseNotebook",
        "policy": { "timeout": "0.02:00:00", "retry": 1, "retryIntervalInSeconds": 30 },
        "typeProperties": {
          "notebook": { "referenceName": "etl_load", "type": "NotebookReference" },
          "sparkPool": { "referenceName": "myPool", "type": "BigDataPoolReference" },
          "parameters": {
            "load_date":       { "value": "@pipeline().parameters.load_date", "type": "string" },
            "pipeline_run_id": { "value": "@pipeline().RunId", "type": "string" }
          }
        }
      },
      {
        "name": "CheckRows", "type": "IfCondition",
        "dependsOn": [ { "activity": "RunNotebook", "dependencyConditions": ["Succeeded"] } ],
        "typeProperties": {
          "expression": {
            "value": "@greater(int(json(activity('RunNotebook').output.status.Output.result.exitValue).rows), 0)",
            "type": "Expression"
          },
          "ifTrueActivities": [
            { "name": "Publish", "type": "SynapseNotebook", "typeProperties": { "...": "..." } }
          ],
          "ifFalseActivities": [
            { "name": "FailEmpty", "type": "Fail",
              "typeProperties": { "message": "etl_load loaded 0 rows", "errorCode": "EMPTY_LOAD" } }
          ]
        }
      }
    ]
  }
}
```

The notebook side that produces that `exitValue`:

```python
import json
from notebookutils import mssparkutils

rows: int = df.count()                       # or read Delta operationMetrics (§14.3)
df.write.format("delta").mode("overwrite").saveAsTable("curated.orders")
mssparkutils.notebook.exit(json.dumps({"status": "ok", "rows": rows}))
```

> 📌 This is the exact contract this repo's `lgr` automates — one Notebook
> activity drives a list of children and writes a structured Delta row per
> child, so your pipeline JSON stays this small.

---

## 18. Pipeline expression language

Expressions start with `@`; inside a string use `@{...}` for interpolation
(`"@{pipeline().RunId}.parquet"`).

### System variables (verified against MS Learn)

| Variable | Meaning |
| --- | --- |
| `@pipeline().DataFactory` | Workspace name |
| `@pipeline().Pipeline` | Pipeline name |
| `@pipeline().RunId` | This run's GUID |
| `@pipeline().TriggerType` | `Manual` / `ScheduleTrigger` / `BlobEventsTrigger` ... |
| `@pipeline().TriggerId` / `.TriggerName` | Trigger identity |
| `@pipeline().TriggerTime` | When the trigger actually fired (UTC ISO 8601) |
| `@pipeline().GroupId` | Run group id |
| `@pipeline()?.TriggeredByPipelineName` | Parent pipeline (if Execute Pipeline) |
| `@pipeline()?.TriggeredByPipelineRunId` | Parent run id |

### Function reference

```text
# Logic / comparison
@equals(a,b) @greater(a,b) @greaterOrEquals(a,b) @less(a,b) @and(x,y) @or(x,y) @not(x) @if(cond, t, f)

# String
@concat('a','b') @substring(s, 0, 4) @replace(s,'a','b') @toLower(s) @toUpper(s)
@trim(s) @split(s, ',') @startsWith(s,'p') @endsWith(s,'x') @indexOf(s,'y') @guid()

# Collection
@contains(coll, x) @length(arr) @first(arr) @last(arr) @empty(x)
@union(a,b) @intersection(a,b) @join(arr, ',') @take(arr, n) @skip(arr, n)

# Conversion
@string(x) @int(x) @float(x) @bool(x) @json(str) @array(x) @createArray(a,b)
@base64(s) @base64ToString(s) @encodeUriComponent(s) @xpath(...)

# Math
@add(a,b) @sub(a,b) @mul(a,b) @div(a,b) @mod(a,b) @min(arr) @max(arr) @rand(lo,hi) @range(start,count)

# Date/time (UTC, ISO 8601)
@utcnow() @utcnow('yyyy-MM-dd') @formatDateTime(ts,'yyyy-MM-dd')
@addDays(ts, -1) @addHours(ts, 2) @addMinutes(ts, 30) @subtractFromTime(ts, 7, 'Day')
@dayOfMonth(ts) @startOfDay(ts) @startOfMonth(ts) @ticks(ts) @convertTimeZone(ts, from, to, fmt)

# Null-safe access
@coalesce(a, b, 'default')   @activity('X')?.output?.value
```

```text
# Common composed examples
@formatDateTime(pipeline().TriggerTime, 'yyyy/MM/dd')                       # partition path
@concat('out/', pipeline().RunId, '.parquet')                              # unique output name
@json(activity('Nb').output.status.Output.result.exitValue).rows           # read exit JSON field
@greater(int(json(activity('Nb').output.status.Output.result.exitValue).rows), 0)   # branch on it
```

---

## 19. Triggers

| Type | Fires when | Key vars |
| --- | --- | --- |
| **Schedule** | Wall-clock recurrence | `@trigger().scheduledTime`, `@trigger().startTime` |
| **Tumbling window** | Fixed contiguous windows; supports dependencies, retry, backfill | `@trigger().outputs.windowStartTime`, `windowEndTime` |
| **Storage event** | Blob created/deleted | see below (Synapse form) |
| **Custom event** | Event Grid custom event | `@trigger().outputs.body.event...` |

> ⚠️ **Synapse storage/custom-event triggers differ from ADF.** In Synapse use
> `@trigger().outputs.body.fileName` and `@trigger().outputs.body.folderPath`
> (not `@triggerBody().fileName`/`.folderPath`), and
> `@trigger().outputs.body.event` for custom events.

```text
# Wire a storage-event trigger's file into a pipeline parameter (Synapse):
@trigger().outputs.body.fileName
@trigger().outputs.body.folderPath
```

> 📌 All trigger date/time system variables are **UTC, ISO 8601**
> (`2026-06-08T22:20:00.4061448Z`). Convert with `@convertTimeZone(...)`.

---

## 20. Secrets and security

```python
from notebookutils import mssparkutils

# Key Vault via a linked service (workspace MSI path — works in pipelines)
pwd: str = mssparkutils.credentials.getSecret("my-keyvault", "sql-password", "MyKeyVaultLS")
# Key Vault via the running user's identity (interactive)
pwd = mssparkutils.credentials.getSecret("my-keyvault", "sql-password")

token: str = mssparkutils.credentials.getToken("Storage")        # AAD token for a resource
conn: str = mssparkutils.credentials.getConnectionStringOrCreds("MyLinkedService")
```

**Identity model**

| Context | Identity used | Grant it |
| --- | --- | --- |
| Notebook (interactive) | the **running user** (Entra passthrough) | Storage Blob Data Contributor; KV access policy |
| Pipeline | the **workspace MSI** (= workspace name) | same roles, on the MSI |

> ⚠️ Grant **both** your user and the workspace MSI so code works
> interactively *and* in the pipeline. A notebook that reads a secret fine
> interactively can fail in the pipeline if only your user was granted.

> ⚠️ Never hardcode keys/SAS in cells — notebooks are saved, versioned, and
> (in your case) hand-typed from a public mirror. Always go through Key Vault
> or a linked service.

---

## 21. Logging and monitoring

```python
import logging, sys, json

logger = logging.getLogger("my_job")
logger.setLevel(logging.INFO)
# Synapse captures stdout/stderr into the driver log -> Monitor hub.
logger.info("started")

# Structured (JSON) logging — one object per line, queryable downstream
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps({"level": record.levelname, "msg": record.getMessage(),
                           "logger": record.name})

h = logging.StreamHandler(sys.stdout)
h.setFormatter(JsonFormatter())
logger.addHandler(h)
```

**Where to look**

| Surface | What |
| --- | --- |
| **Monitor → Apache Spark applications** | per-app stages, executors, logs |
| **Spark UI / History Server** | DAGs, shuffle, skew, spill, SQL plans |
| **Monitor → Pipeline runs** | activity status, durations, exit values, errors |
| **Log Analytics / App Insights** | if you wire `azure-monitor-opentelemetry` |

> 📌 This repo's `lgr` writes one structured **Delta row per child notebook**
> (status / duration / error) to `_meta.__pipeline_runlog`, so you can query
> run history in SQL instead of scraping logs. See `notebooks/lgr.ipynb` and
> the README's "Querying the log table".

---

## 22. Recipes and patterns

### Incremental load with a high-water mark

```python
from delta.tables import DeltaTable

target: str = "curated.events"
hwm_row = spark.sql(f"SELECT max(event_time) AS hwm FROM {target}").first()
hwm = hwm_row["hwm"] if hwm_row and hwm_row["hwm"] else "1900-01-01"

new = spark.read.format("delta").load(f"{ROOT}/raw/events").filter(F.col("event_time") > F.lit(hwm))
new.write.format("delta").mode("append").saveAsTable(target)
```

### SCD Type 2 (history-tracking dimension) with MERGE

```python
dim = DeltaTable.forName(spark, "curated.dim_customer")
(dim.alias("t").merge(updates.alias("s"), "t.customer_id = s.customer_id AND t.is_current = true")
   .whenMatchedUpdate(condition="t.hash <> s.hash",
                      set={"is_current": F.lit(False), "end_date": F.current_date()})
   .whenNotMatchedInsertAll()
   .execute())
# (followed by an insert of the new current rows for changed keys)
```

### Dedup to the latest record per key

```python
w = Window.partitionBy("id").orderBy(F.col("updated_at").desc())
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

### Idempotent partitioned overwrite (safe re-runs)

```python
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
(today.write.format("delta").mode("overwrite").partitionBy("dt")
      .save(f"{ROOT}/delta/orders"))     # replaces only dt's present in `today`
```

### Parameterized child notebook fan-out (the lgr way)

```python
# Orchestrator notebook (one pipeline activity), sequential children:
specs: list[dict] = [
    {"path": "etl/extract",   "args": {"dt": load_date}},
    {"path": "etl/transform", "args": {"dt": load_date}},
]
for i, spec in enumerate(specs):
    out: str = mssparkutils.notebook.run(spec["path"], 1800, spec["args"])
    logger.info(json.dumps({"child": spec["path"], "index": i, "exit": out}))
```

### Schema-drift-tolerant read

```python
df = (spark.read.format("delta").option("mergeSchema", "true").load(path))
# or pin a schema and let extra cols land in _corrupt_record (CSV/JSON PERMISSIVE)
```

---

## 23. Gotchas and footguns

> ⚠️ **`mssparkutils.notebook.exit()` only accepts a string.** JSON-encode
> structured returns; decode in the pipeline with `@json(...)`.

> ⚠️ **`exit()` interactively throws.** In a notebook it stops remaining cells
> by raising — expected, not a bug.

> ⚠️ **`count()` is a full scan.** Use `df.limit(1).count() > 0` for existence,
> Delta `operationMetrics` for post-write counts.

> ⚠️ **`toPandas()` / `collect()` pull to the driver.** A frame bigger than
> driver memory OOMs. Filter/aggregate first; enable Arrow.

> ⚠️ **Functions on a partition column kill pruning.** `WHERE dt = '2026-06-08'`
> prunes; `WHERE year(dt) = 2026` reads everything.

> ⚠️ **`union` is positional.** Use `unionByName(..., allowMissingColumns=True)`
> when schemas differ in order or columns.

> ⚠️ **Timestamps are stored UTC.** `spark.sql.session.timeZone` controls
> display; set it explicitly (`UTC`) for reproducible date math.

> ⚠️ **Don't recreate the session.** No `SparkSession.builder.getOrCreate()` in
> Synapse — use the provided `spark`.

> ⚠️ **`%run` shares state; `notebook.run` does not.** Reach for `%run` to
> share helpers, `notebook.run` to isolate a unit.

> ⚠️ **VACUUM is destructive** to time travel — keep retention ≥ your rollback
> window.

> ⚠️ **Synapse event-trigger variables ≠ ADF.** Use
> `@trigger().outputs.body.fileName` in Synapse.

> ⚠️ **Wide `inferSchema`/`multiLine` reads are slow.** Supply an explicit
> schema for production paths.

> ⚠️ **Python UDFs disable pushdown.** Prefer built-ins; then `pandas_udf`.

> 📌 **Decimal for money**, not float — `DecimalType(18, 2)` avoids binary
> rounding error.

---

## 24. Quick reference appendix

### One-screen DataFrame verbs

```python
spark.read.format(fmt).option(k, v).load(path)        # read
df.select / .selectExpr / .drop                       # project
df.filter / .where                                    # filter
df.withColumn / .withColumnRenamed / .withColumns     # derive
df.groupBy(...).agg(...)                              # aggregate
df.join(other, on, how)                               # join
F.<fn>.over(Window.partitionBy(...).orderBy(...))      # window
df.orderBy / .distinct / .dropDuplicates / .limit     # shape
df.union / .unionByName / .intersect / .exceptAll     # set ops
df.repartition / .coalesce / .cache / .persist        # tune
df.write.format(fmt).mode(m).partitionBy(...).save(p) # write
df.count / .collect / .take / .show / .toPandas       # actions
```

### Session config quick set

```python
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "auto")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
```

### mssparkutils one-liners

```python
from notebookutils import mssparkutils
mssparkutils.fs.ls(path); mssparkutils.fs.cp(a, b, True); mssparkutils.fs.rm(p, True)
mssparkutils.fs.cp(abfss, "file:/tmp/x", False)               # abfss -> driver
mssparkutils.notebook.run("nb", 600, {"k": "v"})              # run child
mssparkutils.notebook.exit(json.dumps(payload))               # return to pipeline
mssparkutils.credentials.getSecret("kv", "name", "kvLS")      # secret
mssparkutils.runtime.context["currentNotebookName"]           # who am I
```

### Pipeline expression one-liners

```text
@pipeline().RunId                                             # run id
@formatDateTime(pipeline().TriggerTime,'yyyy-MM-dd')         # trigger date
@activity('Nb').output.status.Output.result.exitValue        # notebook return
@json(activity('Nb').output.status.Output.result.exitValue).rows
@item()                                                      # ForEach element
@trigger().outputs.body.fileName                             # storage-event file (Synapse)
```

---

*Reference checked against Microsoft Learn (Synapse Spark utilities + ADF/Synapse
system variables), June 2026. PySpark APIs target Synapse Spark 3.3/3.4. For this
repo's orchestration logger, see `README.md`, `notebooks/lgr.ipynb`, and `tools/`.*
