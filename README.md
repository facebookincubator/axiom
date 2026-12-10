[![Linux Build](https://github.com/facebookincubator/axiom/actions/workflows/linux.yml/badge.svg)](https://github.com/facebookincubator/axiom/actions/workflows/linux.yml)
[![macOS Build](https://github.com/facebookincubator/axiom/actions/workflows/macos.yml/badge.svg)](https://github.com/facebookincubator/axiom/actions/workflows/macos.yml)
[![Velox](https://img.shields.io/endpoint?url=https://gist.githubusercontent.com/mbasmanova/5cb356397f7f9a4435cf716ffcdffe08/raw/velox-status.json)](https://github.com/facebookincubator/velox)

## License

Axiom is licensed under the Apache 2.0 License. A copy of the license
[can be found here.](LICENSE)

## Getting Started

### Get the Source

```
git clone --recursive https://github.com/facebookincubator/axiom.git
cd axiom
```

If you already cloned without `--recursive`, initialize the Velox submodule:

```
git submodule sync --recursive
git submodule update --init --recursive
```

### System Requirements

Axiom requires a C++20 compiler. Supported platforms:

- **Linux**: Ubuntu 22.04+ with gcc 11+ (tested up to gcc 14) or clang 15+
- **macOS**: macOS 13+ with Apple Clang 15+ (Xcode 15+)

### Setting up Dependencies

Axiom uses Velox's dependency setup scripts. On macOS, dependencies are
installed to `deps-install/` by default. Set `INSTALL_PREFIX` to control
the installation directory:

```
export INSTALL_PREFIX=$(pwd)/deps-install
```

Then run the appropriate script for your platform:

**macOS:**

```
VELOX_BUILD_SHARED=ON PROMPT_ALWAYS_RESPOND=y velox/scripts/setup-macos.sh
```

**Ubuntu:**

```
VELOX_BUILD_SHARED=ON PROMPT_ALWAYS_RESPOND=y velox/scripts/setup-ubuntu.sh
```

`VELOX_BUILD_SHARED=ON` ensures dependencies are built for shared linking,
which is required by the Velox mono library used in Axiom.

The Iceberg connector has an additional iceberg-cpp dependency, which needs a
C++23 compiler (gcc 14+ or clang 18+). Build Axiom with the same compiler, for
example by setting `CC` and `CXX` for both: iceberg-cpp's libraries need that
compiler's C++ standard library. Install iceberg-cpp before building with
`AXIOM_ENABLE_ICEBERG_CPP=ON`:

```
scripts/setup-iceberg-cpp.sh
```

The setup script installs nanoarrow and the Iceberg C++ core, data, and REST
libraries into `deps-install/iceberg-cpp`. To install elsewhere, set
`ICEBERG_CPP_INSTALL_PREFIX` for the script and pass the same path to CMake as
`AXIOM_ICEBERG_CPP_PREFIX`. Run the setup script again if your existing Iceberg C++
install bundles its own copy of nanoarrow.

Axiom pins the **same nanoarrow release and avro-cpp commit as the pinned
Iceberg C++ revision**.

- **nanoarrow 0.9.0** builds the Arrow C Data Interface batches returned to
  Iceberg. The setup script downloads and verifies the Apache Arrow source
  archive and installs one static library. Iceberg C++ and Axiom both use that
  install. The CMake package is under `<prefix>/lib/cmake/nanoarrow/`.
- **avro-cpp** at commit `3a207fa6e87c535b95eafca4cf5a6ef524d77df2` decodes
  Avro manifests and manifest lists. The setup script builds Iceberg C++ with
  `ICEBERG_BUILD_BUNDLE=OFF`, so only Axiom needs avro-cpp. When you configure
  Axiom with `AXIOM_ENABLE_ICEBERG_CPP=ON`, CMake fetches the Apache Avro
  repository and builds `lang/c++`. The source is under
  `<build-dir>/_deps/iceberg-avro-cpp-src/` by default.

### Building

On macOS, pass the path to the installed dependencies via `EXTRA_CMAKE_FLAGS`:

```
EXTRA_CMAKE_FLAGS="-DCMAKE_PREFIX_PATH=$(pwd)/deps-install" make debug
```

To build with iceberg-cpp, add `-DAXIOM_ENABLE_ICEBERG_CPP=ON` to
`EXTRA_CMAKE_FLAGS`.

Other build targets:

```
make release                        # optimized build
make unittest                       # build and run tests
```

### Running Tests

```
ctest --test-dir _build/debug -j 8 --output-on-failure
```

To run a subset of test executables, use `-R` with a regex. Add `-N`
to list matching tests without running them.

```
ctest --test-dir _build/debug -R axiom_optimizer      # run all optimizer tests
ctest --test-dir _build/debug -R axiom_cli_test       # run CLI tests only
```

To run individual test cases within an executable, use `--gtest_filter`:

```
_build/debug/axiom/optimizer/tests/axiom_optimizer_tests --gtest_filter="AggregationPlanTest.*"
```

### Try the CLI

The interactive SQL CLI runs queries against an in-memory TPC-H dataset:

```
_build/debug/axiom/cli/presto_sql
```

```
SQL> select count(*) from nation;
ROW<count:BIGINT>
-----
count
-----
   25
(1 rows in 1 batches)
```

### Query Your Own Data

The [Hive connector](axiom/connectors/hive/README.md) can query Parquet,
DWRF, and CSV files on the local filesystem. Each subdirectory under the
data path is treated as a table.

#### Parquet Files

For Parquet (and DWRF) files, use `axiom_hive_import` to auto-infer schema and
compute statistics from file headers.

The example below uses the [NYC Taxi & Limousine Commission Trip Record
Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) — a
public dataset of ~3 million yellow taxi trips from January 2024 (~50 MB).

**1. Download the data:**

```bash
mkdir -p /tmp/nyc_taxi/trips
curl -o /tmp/nyc_taxi/trips/yellow_tripdata_2024-01.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
```

**2. Import (generate `.schema` and `.stats` metadata):**

```bash
_build/debug/axiom/cli/axiom_hive_import --data_path /tmp/nyc_taxi
```

```
Importing 1 table(s) from '/tmp/nyc_taxi' (format: parquet)
  trips ... done (0.42s)
Imported 1 table(s).
```

**3. Query:**

```bash
_build/debug/axiom/cli/presto_sql --data_path /tmp/nyc_taxi
```

```
SQL> SELECT count(*) FROM trips;
-------
  count
-------
2964624

SQL> SELECT passenger_count, avg(total_amount) AS avg_total
     FROM trips GROUP BY 1;
----------------+-----------
passenger_count | avg_total
----------------+-----------
              1 |     26.21
              2 |     29.52
              3 |     29.14
...
```

To add more months, download additional files into the same `trips/`
directory and re-run `axiom_hive_import --force` to regenerate metadata.

#### CSV Files

For CSV files, create the table with schema first, then copy the files in.

**1. Create the data directory and the table with schema:**

```bash
mkdir -p /tmp/my_data
_build/debug/axiom/cli/presto_sql --data_path /tmp/my_data --data_format text \
  --query "CREATE TABLE sales (id INTEGER, name VARCHAR, amount DOUBLE)
           WITH (format = 'text', \"field.delim\" = ',')"
```

**2. Copy CSV files into the table directory:**

```bash
cp data.csv /tmp/my_data/sales/
```

Optionally, run `axiom_hive_import` to collect column statistics for the
optimizer:

```bash
_build/debug/axiom/cli/axiom_hive_import --data_path /tmp/my_data --data_format text
```

**3. Query:**

```bash
_build/debug/axiom/cli/presto_sql --data_path /tmp/my_data --data_format text
```

```
SQL> SELECT * FROM sales;
---+-------+-------
id | name  | amount
---+-------+-------
 1 | Alice |  100.5
 2 | Bob   |    200
 3 | Carol | 150.75
```

## Code Organization

Axiom is a set of reusable and extensible components designed to be compatible
with Velox. These components are:

- SQL Parsers: [PrestoSQL](axiom/sql/presto/README.md) and Spark SQL.
  - top-level “sql” directory: “presto” and “spark”
- Logical Plan - a representation of SQL relations and expressions.
  - top-level “logical_plan” directory
- Cost-based [Optimizer](axiom/optimizer/README.md) compatible with Velox
  execution.
  - top-level “optimizer” directory
- Query Runner capable of orchestrating multi-stage Velox execution.
  - top-level “runner” directory
- Connector - an extension of Velox Connector APIs to provide functionality
  necessary for query parsing and planning.
  - top-level “connectors” directory

  | Connector | Description |
  |-----------|-------------|
  | [Hive](axiom/connectors/hive/README.md) | Local filesystem connector for Parquet, DWRF, and TEXT (including CSV) files. |
  | [TPC-H](axiom/connectors/tpch/README.md) | Read-only, in-memory TPC-H benchmark data. |
  | [System](axiom/connectors/system/README.md) | Read-only metadata tables for session properties and active queries. |
  | [Test](axiom/connectors/tests/README.md) | In-memory read-write connector for unit testing. |
  | [File](axiom/connectors/file/README.md) | Read-only connector multi-utility for running sql on raw files |
- Application helpers - pieces an application uses to combine the components
  above, such as turning its session properties into each component's
  configuration and generating query IDs.
  - top-level “application” directory
- [CLI](axiom/cli/README.md) - Interactive SQL command line for executing
  queries against in-memory TPC-H dataset and local Hive data.
  - top-level “cli” directory
- [Collagen](axiom/spark_connect/docs) - a Spark Connect server that runs
  PySpark DataFrame programs on Axiom. Built with `-DAXIOM_ENABLE_COLLAGEN=ON`.
  - top-level “spark_connect” directory: translates Spark Connect plans and
    data types into Axiom logical plans and Velox types
  - top-level “pyspark” directory: the server, its runners, and Python client
    modules such as `axiom.pyspark.explain`
  - “functions/sparksql” directory: Spark's function semantics

Design docs of features built across several components are in
[axiom/docs](axiom/docs):

- [EXPLAIN](axiom/docs/Explain.md) - what EXPLAIN prints for each type,
  format and setting, and EXPLAIN ANALYZE.
- [Table Functions](axiom/docs/TableFunctions.md) - functions a query calls
  like a table, which expand into logical plans.
- [Vector Search](axiom/docs/VectorSearch.md) - vector indexes on tables, built
  by REFRESH and searched by `vector_search`.

These components can be used to put together single-node or distributed
execution. Single-node execution can be single-threaded or multi-threaded.

<img src="axiom-components.png" alt="Axiom Components" width="400">

The query processing flow goes like this:

```mermaid
flowchart TD
    subgraph p[Parser & Analyzer]
        sql["`SQL
        (PrestoSQL, SparkSQL, PostgresSQL, etc.)`"]
        df["`Dataframe
        (PySpark)`"]
        sql --> lp[Logical Plan]
        df --> lp
    end

    subgraph o[Optimizer]
        lp --> qg[Query Graph]
        qg --> plan[Physical Plan]
        plan --> velox[Velox Multi-Fragment Plan]
    end
```

SQL Parser parses the query into Abstract Syntax Tree (AST), then resolves names
and types to produce a Logical Plan. The Optimizer takes a Logical Plan and
produces an optimized executable multi-fragment Velox plan. Finally, LocalRunner
creates and executed Velox tasks to produce a query result.

EXPLAIN command can be used to print an optimized multi-fragment Velox plan
without executing it.

```
SQL> explain  select count(*) from nation;
Fragment 2: numRemotePartitions=4:
-- PartitionedOutput[2][SINGLE Presto] -> count:BIGINT
  -- Aggregation[1][PARTIAL count := count()] -> count:BIGINT
    -- TableScan[0][table: nation, scale factor: 0.01] ->
       Estimate: 25 rows, 0B peak memory

Fragment 1: numRemotePartitions=1:
-- Aggregation[5][FINAL count := count("count")] -> count:BIGINT
  -- LocalPartition[4][GATHER] -> count:BIGINT
    -- Exchange[3][Presto] -> count:BIGINT
       Input Fragment 2
```

EXPLAIN ANALYZE command can be used to execute the query and print Velox plan
annotated with runtime statistics.

```
SQL> explain analyze select count(*) from nation;
Fragment 2: numRemotePartitions=4:
-- PartitionedOutput[2][SINGLE Presto] -> count:BIGINT
   Output: 16 rows (832B, 16 batches), Cpu time: 545.76us, Wall time: 643.00us, Blocked wall time: 0ns, Peak memory: 16.50KB, Memory allocations: 80, Threads: 16, CPU breakdown: B/I/O/F (56.46us/91.04us/369.00us/29.26us)
  -- Aggregation[1][PARTIAL count := count()] -> count:BIGINT
     Output: 16 rows (512B, 16 batches), Cpu time: 548.82us, Wall time: 619.02us, Blocked wall time: 0ns, Peak memory: 64.50KB, Memory allocations: 80, Threads: 16, CPU breakdown: B/I/O/F (48.04us/18.53us/451.92us/30.33us)
    -- TableScan[0][table: nation, scale factor: 0.01] ->
       Estimate: 25 rows, 0B peak memory
       Input: 25 rows (0B, 1 batches), Output: 25 rows (0B, 1 batches), Cpu time: 1.43s, Wall time: 1.43s, Blocked wall time: 7.20ms, Peak memory: 97.75KB, Memory allocations: 10, Threads: 16, Splits: 1, CPU breakdown: B/I/O/F (24.86us/0ns/1.43s/4.46us)

Fragment 1: numRemotePartitions=1:
-- Aggregation[5][FINAL count := count("count")] -> count:BIGINT
   Output: 1 rows (32B, 1 batches), Cpu time: 72.03us, Wall time: 84.37us, Blocked wall time: 0ns, Peak memory: 64.50KB, Memory allocations: 5, Threads: 1, CPU breakdown: B/I/O/F (8.22us/53.59us/6.62us/3.60us)
  -- LocalPartition[4][GATHER] -> count:BIGINT
     Output: 32 rows (384B, 8 batches), Cpu time: 153.32us, Wall time: 1.16ms, Blocked wall time: 1.42s, Peak memory: 0B, Memory allocations: 0, CPU breakdown: B/I/O/F (20.37us/103.67us/20.78us/8.50us)
    -- Exchange[3][Presto] -> count:BIGINT
       Input: 16 rows (192B, 4 batches), Output: 16 rows (192B, 4 batches), Cpu time: 266.95us, Wall time: 299.90us, Blocked wall time: 5.70s, Peak memory: 320B, Memory allocations: 5, Threads: 4, Splits: 4, CPU breakdown: B/I/O/F (172.46us/0ns/93.41us/1.08us)
       Input Fragment 2
```

## Advance Velox Version

Axiom integrates Velox as a Git submodule, referencing a specific commit of the
Velox repository. The Velox badge at the top of this README shows the current
commit and how far behind it is from Velox main.

[See what changed since the current Velox commit.](https://github.com/facebookincubator/velox/compare/698884db7d626c6aca5100582831de7927735ecf...main)
<!-- pre-commit check-velox-readme validates the SHA above matches the submodule -->

Advance Velox when your changes depend on code in Velox that
is not available in the current commit, or when the submodule falls too far
behind. To update the Velox version, follow these steps:

```bash
git -C velox checkout main
git -C velox pull
git add velox
```

Build and run tests to ensure everything works. The pre-commit hook will
automatically update the Velox compare link in this README. Submit a PR, get
it approved and merged.

### Test Against an Unlanded Velox Change

CI clones the submodule from the URL in `.gitmodules`, so it cannot see a commit
that only exists in a Velox fork. Testing a Velox pull request against Axiom
therefore takes four extra steps.

**1. Put the change on a Velox branch and push it to your Velox fork.** Branch
from Velox main. If an unrelated breakage on main hides the result, pass the
commit Axiom pins to `git checkout -b` in place of `origin/main` — `git ls-tree
HEAD velox`, run from the Axiom root, prints it — and accept that the version
bump goes untested.

```bash
cd velox
git fetch origin main
git checkout -b <velox-test-branch> origin/main
git cherry-pick <commit>          # or apply the patch
git push https://github.com/<your-github-user>/velox.git <velox-test-branch>
cd ..
```

**2. Record the new submodule commit and point `.gitmodules` at your fork.**
Step 1 already left the submodule on the commit to record.

```bash
git add velox
# Replace facebookincubator/velox with <your-github-user>/velox.
$EDITOR .gitmodules
git add .gitmodules
git commit -m "test: Point Velox at <the change>"
```

**3. Push the branch to your Axiom fork and open a pull request inside the
fork**, against the fork's `main`. The workflows run on `pull_request` and on
pushes to `main` only, so pushing a branch does not start them, and keeping the
pull request in the fork leaves the experiment off the upstream repository.

**4. Revert the submodule commit and the `.gitmodules` URL** before opening a
real pull request. The change lands in Velox first; Axiom picks it up the next
time the version is advanced.
