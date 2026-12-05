# spark-parallel-ledger-etl

A Spring Batch job that runs four independent accounting computations **in parallel on a single Apache Spark
session** and bulk-loads the results into SQL Server.

It is a portfolio project about **explicit Java concurrency around a data pipeline**: bounded parallelism,
fail-fast cancellation, a serial fallback policy, and benchmarks that anyone can reproduce.

> **Status: work in progress.** Sections marked *(planned)* describe the target design, not code that exists yet.
> See the [Roadmap](#roadmap).

## What it does

The source is an invented general ledger in SQL Server (schema `src`): legal entities, a chart of accounts,
daily exchange rates and millions of journal lines, generated deterministically.

The job produces four outputs (schema `out`):

| Output           | Content                                                      |
|------------------|--------------------------------------------------------------|
| Trial balance    | Debit and credit totals per entity, account and period       |
| Income statement | Monthly revenue and expenses per entity                      |
| Balance sheet    | Assets, liabilities and equity at the end of the period      |
| VAT summary      | Taxable amount and VAT per rate and period                   |

The four computations do not depend on each other, so they can run at the same time on a shared Spark session.
The interesting part is controlling that concurrency: how many run together, what happens when one fails,
and when running them one after another is actually faster.

## Architecture *(planned)*

```mermaid
flowchart LR
    P[Job parameters<br/>mode, period, entity] --> V[Parameter validation]
    V --> S1[Step 1<br/>Ensure output schema]
    S1 --> S2[Step 2<br/>Source data checks]
    S2 --> S3[Step 3<br/>Quality checks<br/>balanced entries, FX rates]
    S3 --> S4{{Step 4<br/>Parallel orchestration}}
    S4 --> TB[Trial balance]
    S4 --> IS[Income statement]
    S4 --> BS[Balance sheet]
    S4 --> VAT[VAT summary]
    TB & IS & BS & VAT --> S5[Step 5<br/>Report and audit]
```

- One `SparkSession` (local mode) shared by all computations.
- Sources are read from SQL Server with partitioned JDBC reads.
- Results are written by one of two interchangeable writers (see [Load modes](#load-modes-planned)).
- Spring Batch metadata lives in SQL Server, in its own schema (`batch`).

## Concurrency design *(planned)*

- **Explicit parallelism.** The orchestration step submits the four computations to an `ExecutorService`
  (or virtual threads) in plain Java, instead of hiding the threads in framework configuration.
- **Bounded.** A semaphore caps how many computations run at once, to protect the database from too many
  concurrent bulk loads.
- **Serial fallback.** An immutable, configurable policy switches to sequential execution above a resource
  threshold, smallest computation first.
- **Fail-fast.** The first failure cancels the other computations and the job ends as `FAILED`. The README will
  compare this with a Spring Batch split, which waits for every flow to finish.
- **Fair scheduling.** Each computation runs in its own Spark FAIR scheduler pool, so cores freed by a finished
  computation go to the ones still running.
- **Stateless components.** Each computation returns its result; shared beans hold no mutable state.

## Load modes *(planned)*

- **FULL**: drop indexes, truncate, bulk load, rebuild indexes.
- **UPDATE**: recompute a single period into a staging table, then delete and re-insert that period in one
  transaction.

Two writers, compared in the benchmarks:

- Spark's standard JDBC writer (batched inserts);
- SQL Server bulk copy per partition (native bulk protocol, table lock on heap tables, capped number of
  concurrent connections).

## Tech stack

| Component       | Version                     |
|-----------------|-----------------------------|
| Java            | 25 (Temurin 25.0.5)         |
| Spring Boot     | 4.1.3                       |
| Spring Batch    | 6.0                         |
| Apache Spark    | 4.2.1 (Scala 2.13, local mode) |
| SQL Server      | 2022, in Docker             |
| Build           | Maven 3.9.11 via Maven Wrapper |

## Getting started

Prerequisites: **JDK 25** (25.0.3 or later) and **Docker Desktop**. Maven is not needed: the wrapper downloads it.

```bash
cp .env.example .env          # Windows cmd: copy .env.example .env   - then change the passwords
docker compose up -d          # SQL Server + one-shot init: database, schemas, application login
./mvnw spring-boot:run        # Windows cmd: mvnw.cmd spring-boot:run
```

### Generate the source data

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=generate        # Windows cmd: mvnw.cmd ...
```

The `generate` profile recreates the source tables and fills them with about 1 million journal lines,
then the application exits. For a larger dataset (about 10 million lines):

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=generate -Dspring-boot.run.arguments=--ledger.generator.entries=4000000
```

The data is deterministic: the same seed always produces the same rows, whatever the number of cores.

**Running from an IDE:** copy the JVM options listed in the `spark.jvm.args` property of `pom.xml` into the run
configuration. Spark needs them to access JDK internals on Java 17 and later.

**Resetting the database:** `docker compose down -v` removes the container and its data volume. This is also
needed after changing the passwords in `.env`, because SQL Server stores them on first start.

## Configuration

Local settings live in `.env` (git-ignored), read by both Docker Compose and Spring Boot.

| Variable                    | Purpose                                              |
|-----------------------------|------------------------------------------------------|
| `MSSQL_SA_PASSWORD`         | SQL Server administrator password                    |
| `APP_DB_PASSWORD`           | Password of the application login `ledger_app`       |
| `SQLSERVER_CPUS`            | CPU limit of the SQL Server container                |
| `SQLSERVER_MEM_LIMIT`       | Memory limit of the SQL Server container             |
| `SQLSERVER_MEMORY_LIMIT_MB` | SQL Server's own memory cap, below the container limit |

## Project structure

```text
.
├── docker-compose.yml                  SQL Server + init container
├── docker/sqlserver/init.sql           database, schemas, application login
├── src/main/java/dev/parallelledger/etl
│   ├── spark/                          SparkSession bean and its typed settings
│   └── generator/                      synthetic source data ("generate" profile)
├── src/main/resources
│   ├── application.yml                 datasource, Spark and generator settings
│   ├── db/source-schema.sql            source tables (src)
│   └── generator/*.sql                 the generated data, written in Spark SQL
└── pom.xml
```

## Benchmarks *(planned)*

**Method**

- Same machine and the same seeded data for every run; versions and hardware listed below.
- Phases measured separately (computation, write, index build) from the Spring Batch job repository.
- Five runs per scenario, the first one discarded; median, minimum and maximum reported.
- Outputs verified with row counts and checksums.

**Scenarios**

- Serial vs parallel, with 2-3 data volumes and `local[2]`, `local[4]`, `local[6]`.
- Spark JDBC writer vs SQL Server bulk copy.
- Indexes created before vs after loading.
- FULL vs UPDATE.

**Hardware:** Dell XPS 15 7590, Intel i7-9750H (6 cores, 12 threads), 32 GB RAM, SSD, Windows 11, on AC power.
Spark and SQL Server share the same machine; the SQL Server container is limited to 4 CPUs and 6 GB.

Results: *to be added.*

## Design notes

- **Log4j2 instead of Logback.** Spark is built on Log4j2; using Logback as well would put two SLF4J bindings on
  the classpath.
- **Jackson 2 pinned to Spark's version.** Spring Boot 4 uses Jackson 3 (`tools.jackson`) for itself, Spark still
  uses Jackson 2. They live in different packages, but Jackson 2 must match the version Spark was built with.
- **`--add-opens` JVM options.** Spark accesses JDK internals that are closed by default since Java 17.
- **No foreign keys on source tables.** They would slow down bulk loading of millions of rows; integrity is checked
  by the job's verification steps instead.
- **Batch metadata in its own schema, created with READ COMMITTED.** Keeps framework tables apart from data and
  avoids deadlocks on the metadata tables when job executions are created concurrently on SQL Server.

- **One shared `SparkSession`.** Created once as a Spring bean and stopped on shutdown. Spark accepts jobs from
  several threads at the same time, which is what the parallel step relies on.
- **Spark web UI disabled.** Nobody watches a batch job while it runs; turning the UI off saves memory and
  threads and avoids opening port 4040 (on Windows, the development OS, that triggers a firewall prompt).
  Set `ledger.spark.ui-enabled=true` to inspect a run locally.
- **Adaptive Query Execution, tuned only where it matters.** AQE is on by default in Spark 4.2. The configuration
  changes just four settings: larger target partitions (128 MB), a 32 MB minimum, `parallelismFirst=false` so
  that the 128 MB is the target rather than only an upper limit (several computations share the cores, so fewer
  and larger tasks are preferred), and a 64 MB broadcast threshold for the small lookup tables. Settings equal to Spark's defaults are not repeated.
- **Deterministic generator in Spark SQL.** Every value is a hash of (seed, entry id, salt) instead of a random
  number, so the dataset does not change with the number of partitions. Each journal entry is expanded into
  lines by joining it with a small table of posting rules, so every entry balances by construction.
- **Row counts from the database.** After a load, rows are counted with `COUNT_BIG(*)` in SQL Server instead of
  `Dataset.count()`, which would compute the whole dataset a second time.

## Roadmap

- [x] Project skeleton: Maven Wrapper, Spring Boot 4.1, Spark 4.2 dependencies, SQL Server in Docker
- [x] Source schema
- [ ] `SparkSession` bean and typed configuration
- [ ] Deterministic data generator
- [ ] Job: parameter validation, schema and quality checks
- [ ] Parallel orchestration step: bounded, fail-fast, serial fallback
- [ ] FULL mode with both writers
- [ ] UPDATE mode
- [ ] Tests: Testcontainers, fault injection
- [ ] Benchmarks
- [ ] Observability: JSON logs, metrics and traces with OpenTelemetry (one span per computation, to see them overlap)
- [ ] CI with GitHub Actions

## License

[MIT](LICENSE). This is a personal project, written from scratch on personal time and hardware, with a synthetic dataset.
