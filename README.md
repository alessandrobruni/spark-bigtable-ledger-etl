# spark-parallel-ledger-etl

A Spring Batch job that runs four independent accounting computations **in parallel on a single Apache Spark
session** and writes the results to SQL Server.

It is a portfolio project about **explicit Java concurrency around a data pipeline**: bounded parallelism,
fail-fast cancellation, a serial fallback policy, and benchmarks that anyone can reproduce.

![Pipeline: source data, checks in order, four calculations in parallel on one SparkSession, report and audit](docs/images/pipeline.svg)

> **Status: work in progress.** The job runs end to end; sections marked *(planned)* describe what comes next.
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

## Architecture

![Architecture: a JVM with Spring Batch and Spark, and SQL Server in Docker, on one laptop](docs/images/architecture.svg)

- One `SparkSession` (local mode) shared by all computations.
- Sources are read once from SQL Server with a partitioned JDBC read and cached in Spark memory.
- Each computation is a Spark SQL query; results are written with Spark's JDBC writer (see [Load modes](#load-modes)).
- Spring Batch metadata lives in SQL Server, in its own schema (`batch`).

## Concurrency design

![Concurrency: the same four calculations in series, in parallel with a limit of 3, and in a fail-fast run](docs/images/concurrency.svg)

- **Explicit parallelism.** `ParallelComputationRunner` starts one virtual thread per computation with
  `Executors.newThreadPerTaskExecutor`, in plain Java, instead of hiding the threads in a Spring Batch split.
- **Bounded, in plan order.** Only the job thread starts computations: up to
  `ledger.orchestration.max-concurrent` (default 3), then a new one each time one finishes. The limit protects
  SQL Server from too many concurrent writes.
- **Heaviest first.** Each computation declares a relative weight. In parallel the heaviest start first: with a
  limit of 3 and 4 computations, a light one fills the gap at the end instead of a heavy one starting last.
- **Serial fallback.** `ExecutionPolicy` is plain, immutable Java: below a heap threshold, or when forced by
  configuration, the plan has a limit of 1 and the same code runs the computations one at a time, lightest first
  (early results, cheap failures).
- **Fail-fast.** Results are taken in completion order with an `ExecutorCompletionService`. At the first failure
  the running computations are cancelled (Spark jobs stopped by job tag, threads interrupted) and the pending
  ones are never started. The step fails and the job ends as `FAILED`. A Spring Batch split would wait for every
  flow to finish before reporting the failure.
- **No thread left behind.** The executor is closed with try-with-resources: `close()` waits for every thread,
  so nothing is still writing when the step reports its status.
- **Fair scheduling.** Each computation runs its Spark jobs in its own FAIR pool (`fairscheduler.xml`), so the
  cores are shared between the computations running at the same time, and cores freed by a finished one go to
  the others.
- **Stateless components.** Computations are singletons without mutable fields: everything a run needs comes in
  as a parameter, and results go back through the `Future`, never through shared fields.
- **Tested without Spark.** `ParallelComputationRunnerTest` checks the order, the limit, fail-fast and the serial
  plan with fake computations. Latches drive every step, so the tests take milliseconds and never depend on
  timing.

What happens when a computation fails:

```mermaid
sequenceDiagram
    participant J as Step 4 (job thread)
    participant BS as calc-1 balance-sheet
    participant TB as calc-2 trial-balance
    participant IS as calc-3 income-statement
    participant VAT as calc-4 vat-summary
    Note over BS,IS: limit 3, heaviest first
    Note over VAT: pending, not started
    TB-->>J: fails
    J->>BS: cancel Spark jobs by tag + interrupt
    J->>IS: cancel Spark jobs by tag + interrupt
    Note over VAT: never started
    Note over J: close() waits for all threads, step FAILED
```

## Load modes

| Run | Output replaced | How |
|-----|-----------------|-----|
| `mode=FULL` | whole tables | `TRUNCATE`, then parallel JDBC inserts |
| `mode=UPDATE period=2025-11` | one month | staging table, then `DELETE` + `INSERT ... SELECT` in **one transaction** |
| `entity=IT01` (with either mode) | one company | same as UPDATE, filtered by entity |

- **UPDATE reads history up to the end of the month**, because the balance sheet is cumulative; the monthly
  outputs use only the lines of that month.
- **Slices are replaced atomically.** Spark writes the new rows to a staging table in parallel; then one
  transaction deletes the old slice and copies the new one in. Until the commit, readers see the old data, and a
  failure leaves the table as it was.
- **Writers.** Spark's standard JDBC writer (batched inserts) is implemented. A SQL Server bulk copy writer
  (native bulk protocol, table lock on heap tables) is planned, to be compared in the benchmarks.

## Tech stack

| Component       | Version                     |
|-----------------|-----------------------------|
| Java            | 25 (Temurin 25.0.5)         |
| Spring Boot     | 4.1.3                       |
| Spring Batch    | 6.0                         |
| Apache Spark    | 4.2.1 (Scala 2.13, local mode) |
| SQL Server      | 2022 CU27, in Docker        |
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

### Run the job

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL"                        # everything
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=UPDATE period=2025-11"       # one month
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL entity=IT01"            # one company
```

| Parameter | Values | Rule |
|-----------|--------|------|
| `mode`    | `FULL`, `UPDATE` | required |
| `period`  | `yyyy-MM` | required with `UPDATE`, rejected with `FULL` |
| `entity`  | entity code, e.g. `IT01` | optional |

Invalid parameters stop the job before it starts, with a message that says what is wrong.
The process exit code is 0 when the job completes, 1 otherwise.

Settings can be changed for one run with `--` arguments, for example to compare serial and parallel:

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL --ledger.orchestration.force-serial=true"
```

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
| `SQLSERVER_IMAGE_TAG`       | SQL Server image tag, pinned (default `2022-CU27-GDR2-ubuntu-22.04`) |
| `SQLSERVER_CPUS`            | CPU limit of the SQL Server container                |
| `SQLSERVER_MEM_LIMIT`       | Memory limit of the SQL Server container             |
| `SQLSERVER_MEMORY_LIMIT_MB` | SQL Server's own memory cap, below the container limit |

Main application settings (`ledger-app/src/main/resources/application.yml`):

| Property                                  | Default    | Purpose                                         |
|-------------------------------------------|------------|-------------------------------------------------|
| `ledger.orchestration.max-concurrent`     | 3          | computations running at the same time           |
| `ledger.orchestration.serial-below-heap-mb` | 2048     | below this JVM heap, run one at a time          |
| `ledger.orchestration.force-serial`       | false      | always one at a time (benchmarks)               |
| `ledger.io.read-partitions`               | 6          | parallel JDBC reads of the journal lines        |
| `ledger.io.write-method`                  | bulk-copy  | how rows are written: `jdbc-batch` or `bulk-copy` |
| `ledger.io.write-partitions`              | 4          | JDBC connections per table (`jdbc-batch` only)  |
| `ledger.io.batch-size`                    | 10000      | rows per insert batch                           |
| `ledger.spark.master`                     | local[6]   | Spark worker threads                            |

## Project structure

Four Maven modules. The dependency direction is the point: **the batch module has no Spark dependency**.
It runs computations through the `LedgerComputation` interface; the Spark implementations live in the etl
module, and the app module wires them together. So the concurrency logic can be unit-tested with fake
computations, without starting Spark, and Maven rejects any accidental import across the boundary.

```text
ledger-app ──► ledger-batch ──► ledger-api
     └───────► ledger-etl ────► ledger-api
```

```text
.
├── pom.xml                         parent: versions, Spark JVM options, module list
├── ledger-api                      contract, plain Java: LedgerComputation, RunResources, RunScope, log markers
├── ledger-etl                      Spark: SparkSession, generator, source cache, 4 computations (+ SQL), writers
├── ledger-batch                    Spring Batch: job, checks, parallel runner and policy, audit (+ output schema)
├── ledger-app                      entry point, application.yml, profiles, executable jar
├── docker-compose.yml              SQL Server + init container
├── docker/sqlserver/init.sql       database, schemas, application login
├── scripts                         benchmark: run script (cmd and sh) and SQL report
└── docs/images                     README diagrams: SVG + Excalidraw source (open on excalidraw.com)
```

## Benchmarks

**Method**

- Same machine and the same seeded data for every run; versions and hardware listed below.
- Timings read from the database, not from the console: step times from the Spring Batch job repository,
  computation times from `out.job_audit`.
- Five runs per scenario, the first one discarded as a warm-up; median, minimum and maximum reported.
- Scenarios alternate run by run, so a laptop that gets warmer slows all of them, not just the last one.
- Outputs verified with row counts and checksums.

**Run it**

```bash
scripts\benchmark.cmd             # Windows cmd: 5 runs per mode, parallel and serial alternating
bash scripts/benchmark.sh         # Linux, macOS, Git Bash
```

The script runs the FULL job in parallel and with `--ledger.orchestration.force-serial=true`, tags each run with
job parameters (`bench`, `bench.session`), then prints a report from `scripts/benchmark-report.sql`: `calc_s` is
the wall time of the four computations, `step_s` adds reading and caching the sources. Run logs go to
`target/benchmark/`.

**Scenarios**

- Serial vs parallel: done for 1 million lines (see Results); next with 10 million lines and `local[2]`, `local[4]`.
- Spark JDBC writer vs SQL Server bulk copy.
- Indexes created before vs after loading.
- FULL vs UPDATE.

**Hardware:** Dell XPS 15 7590, Intel i7-9750H (6 cores, 12 threads), 32 GB RAM, SSD, Windows 11, on AC power.
Spark and SQL Server share the same machine; the SQL Server container is limited to 4 CPUs and 6 GB.

**Results: serial vs parallel** (5 December 2026, FULL mode, 1.06 million journal lines, `local[6]`;
4 runs per mode after one warm-up run)

| Mode                | Computations (`calc_s`), median (min-max) | Step incl. reading the sources (`step_s`), median | Whole job (`job_s`), median |
|---------------------|-------------------------------------------|---------------------------------------------------|-----------------------------|
| Parallel, at most 3 | 7.8 s (6.2-8.0)                           | 19.6 s                                            | 20.8 s                      |
| Serial              | 10.1 s (9.5-11.5)                         | 21.9 s                                            | 23.0 s                      |

Numbers as printed by `scripts/benchmark.sh report 20261205-193946`; run logs are not in the repository.

What the numbers say:

- **Parallel saves about 23% on the computations and about 10% on the whole step, not more.** Each Spark query
  already uses all six cores, so three queries at once mostly share the same cores: every computation gets slower
  (in parallel the four durations add up to about 19 s, in series to 10 s). The gain comes from filling idle
  gaps, for example while a single-partition JDBC write keeps only one core busy.
- **Reading and caching the sources takes about 12 s**, longer than all four computations: it is the next thing
  to optimize, before adding more parallelism.
- Small data on one laptop is the hardest case for parallelism. The next scenarios (10 million lines, fewer
  cores) show whether the gap grows or shrinks.

**First test: loading the source data** (generator, 1.06 million journal lines into a table with its primary key
and one secondary index; single runs, to be repeated with the method above)

| Writer                                                          | Writers per table | Time   | Rows per second |
|-----------------------------------------------------------------|-------------------|--------|-----------------|
| Spark JDBC writer, batched INSERTs (10,000 rows per batch)      | 4                 | 258 s  | about 4,100     |
| Same writer, driver bulk copy (`useBulkCopyForBatchInsert=true`) | 1                 | 47 s   | about 22,700    |
| Same writer, driver bulk copy                                   | 4                 | fails with error 4891 | - |

One bulk writer beats four batched-INSERT writers by about 5 times: the write protocol matters more than the
number of writers. `ledger.io.write-method` switches between the two, for the generator and the job outputs.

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

- **Four modules, one rule.** `ledger-api` is the contract between the batch and the Spark side and stays small:
  only what both need. Library modules depend on plain Spring jars, not starters, so logging and
  auto-configuration are chosen in one place, the app module.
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
- **Verification in SQL Server.** The source checks (balanced entries, exchange rates, known accounts) are SQL
  queries that run where the data is; only the counts travel to the application. Period and entity filters use
  bind parameters, never concatenated values.
- **Own job launcher instead of Spring Boot's default runner.** In Spring Batch 6, when a job defines an
  incrementer, the parameters given at launch are ignored and only the next instance is started. The job has
  no incrementer; `LedgerJobRunner` turns the command line arguments into job parameters and adds a unique
  `run.at`, so every launch is a new instance (writes are idempotent, reruns are safe). It also maps the job
  status to the process exit code.
- **Tasklets without a transaction manager.** Spring Batch 6 makes the transaction manager optional for tasklet
  steps. The job uses that: no database transaction stays open around work that can take minutes.
- **Two write strategies, chosen in `application.yml`.** `ledger.io.write-method` picks how rows reach SQL
  Server, for the generator and the job outputs alike (Strategy pattern): `JdbcBatchWrite` sends batched INSERTs
  over several connections, `DriverBulkCopyWrite` turns on the driver's bulk copy (`useBulkCopyForBatchInsert`)
  with one connection per table. `TableWriter` picks the strategy at startup and fails at once if none matches;
  a new way of writing is one new class.
- **Why bulk copy uses one connection per table.** With four writers on the same table, the driver's bulk copy
  failed with error 4891 ("Insert bulk failed due to a schema change"): a bulk insert cannot be recompiled, and
  parallel loads into a freshly created table with indexes change its statistics. One writer is still about 5
  times faster than four batched-INSERT writers. Parallel bulk loads need heap tables without indexes and a table
  lock, with the indexes built afterwards: that is the planned bulk copy writer, a third strategy.
- **Row counts from the database.** After a load, rows are counted with `COUNT_BIG(*)` in SQL Server instead of
  `Dataset.count()`, which would compute the whole dataset a second time.
- **Virtual threads.** The computation threads spend almost all their time waiting for Spark and SQL Server,
  which is what virtual threads are made for. Since Java 24 (JEP 491) a virtual thread no longer pins its carrier
  thread inside `synchronized`, which Spark uses in many places. The limit on parallelism is set by the job
  thread, not by the number of threads.
- **No semaphore, on purpose.** The first version started all the virtual threads at once and limited them
  with a `Semaphore` acquired inside each thread. A test run showed the VAT summary, last in the plan, taking a
  permit before the income statement: the threads race to reach `acquire()`, and a fair semaphore would not help,
  because fairness only orders threads that are already waiting. Now the job thread starts the computations
  itself, one by one in plan order, so the order is guaranteed, no thread sits waiting for a permit, and after a
  failure the pending computations are simply never started. A semaphore stays the right tool when many
  threads submit work on their own.
- **Structured concurrency not used yet.** `StructuredTaskScope` expresses "run these, cancel the rest at the
  first failure" directly, but in Java 25 it is still a preview API. The runner uses stable APIs only; moving to
  it will be a small change once it is final.
- **Cancellation by job tag.** Interrupting a thread does not stop the Spark jobs it started: they keep running
  on Spark's own threads. Each computation tags its jobs (`ledger-<name>`) and `cancel()` calls
  `cancelJobsWithTag`, so exactly that computation's jobs stop.
- **Read once, compute four times.** The source tables are read once, cached in Spark memory and materialized
  before the threads start. The four computations read from memory, and SQL Server serves one read instead of
  four. The cache is released in a `finally` block, also when a computation fails.
- **Audit written by the job thread.** Each result goes to `out.job_audit` as soon as its computation finishes,
  from the completion loop in the job thread, not from the workers. The report step reads the audit back, so
  the numbers it prints come from the database.

## Roadmap

- [x] Project skeleton: Maven Wrapper, Spring Boot 4.1, Spark 4.2 dependencies, SQL Server in Docker
- [x] Source schema
- [x] `SparkSession` bean and typed configuration
- [x] Deterministic data generator
- [x] Job: parameter validation, schema and quality checks
- [x] Parallel orchestration step: bounded, fail-fast, serial fallback
- [x] FULL and UPDATE modes with Spark's JDBC writer
- [x] Unit tests for the runner and the policy, with fake computations (no Spark)
- [x] Write strategies chosen in `application.yml`: batched INSERTs or the driver's bulk copy
- [ ] Third write strategy, own SQL Server bulk copy writer: heap tables, table lock, parallel loads, indexes built afterwards
- [ ] Integration tests: Testcontainers, fault injection
- [ ] Benchmarks
- [ ] Observability: JSON logs, metrics and traces with OpenTelemetry (one span per computation, to see them overlap)
- [ ] CI with GitHub Actions

## License

[MIT](LICENSE). This is a personal project, written from scratch on personal time and hardware, with a synthetic dataset.
