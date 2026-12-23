# Modern Python Data Engineering Mastery 🚀

Welcome to the **Modern Python Data Engineering Mastery** repository. This project is a production-grade, 8-week progressive curriculum designed to take learners from writing basic scripts to building scalable, memory-efficient, robust, and observable data pipelines.

Unlike isolated tutorials where every script starts from scratch, this repository builds **one evolving end-to-end data pipeline** week by week—adding memory safety, resilient ingestion, columnar analytics, relational warehousing, data contracts, concurrency, distributed processing, and orchestration.

## 📂 Repository Architecture

```text
modern-python-data-pipeline/
├── .github/workflows/          # CI/CD pipelines (GitHub Actions running Ruff & Pytest)
├── week1_streaming/            # Week 1: Memory-efficient generators & flattening
├── week2_api_ingestion/        # Week 2: Resilient API extraction & structlog
├── week3_polars_duckdb/        # Week 3: Lazy Polars transforms & DuckDB analytics
├── week4_postgres_loader/      # Week 4: Docker Postgres, bulk COPY & upserts
├── week5_data_contracts/       # Week 5: Pydantic v2 validation & Pytest suites
├── week6_concurrency/          # Week 6: Asyncio I/O & ProcessPoolExecutor CPU scaling
├── week7_pyspark/              # Week 7: Distributed PySpark & Catalyst optimization
├── week8_orchestration/        # Week 8: Typer CLI & Dagster/Airflow workflows
├── .gitignore                  # Excludes .venv, .env, *.jsonl, *.parquet, *.db
├── pyproject.toml              # Unified project config & dependencies managed by uv
├── uv.lock                     # Strict lockfile for absolute reproducibility
└── README.md                   # Master curriculum guide & architectural overview

## 🗺️ End-to-End Pipeline Architecture

```mermaid
flowchart LR
    subgraph W1_W2["1. Ingestion & Streaming"]
        direction TB
        API[("External APIs<br/>(Week 2: Async / Retries)")] --> Stream["Memory-Safe Generators<br/>(Week 1: Flattening & JSONL)"]
    end

    subgraph W5["2. Quality & Contracts"]
        direction TB
        Contract{"Pydantic v2 Contracts<br/>(Week 5: Schema & Types)"}
        DLQ[("Dead Letter Queue<br/>(Invalid Records)")]
        Contract -->|Fail| DLQ
    end

    subgraph W3_W4["3. Analytics & Warehousing"]
        direction TB
        Polars["Polars Lazy Transforms<br/>(Week 3: Parquet / DuckDB)"]
        Postgres[("PostgreSQL Warehouse<br/>(Week 4: Bulk COPY & Upserts)")]
        Polars --> Postgres
    end

    subgraph W6_W7["4. Scale & Compute"]
        direction TB
        Conc["Asyncio & Multiprocessing<br/>(Week 6: Concurrency)"]
        Spark["Distributed PySpark<br/>(Week 7: Catalyst & Partitions)"]
        Conc --> Spark
    end

    subgraph W8["5. Orchestration & CI/CD"]
        direction TB
        Orch["Dagster / Airflow & Typer CLI<br/>(Week 8: Scheduling)"]
        Obs["structlog & GitHub Actions<br/>(Observability & Pytest/Ruff)"]
    end

    Stream --> Contract
    Contract -->|Pass| Polars
    Postgres --> Conc
    Orch -.->|Triggers & Monitors| W1_W2
    Orch -.->|Triggers & Monitors| W3_W4
    Orch -.->|Triggers & Monitors| W6_W7
```

```

## 🎯 How This Curriculum Works for Learners

Each weekly folder is structured to reinforce **both deep understanding and portfolio readiness**:

* **Concept before copy-paste:** Understand why a pattern exists (e.g., streaming vs. loading into RAM, failing fast on `4xx` vs. retrying `429`/`5xx`, idempotent upserts vs. append-only loads) before moving forward.
* **Hands-on implementation (`main.py` / labs):** Build working components that process real or realistic data rather than toy one-liners.
* **Observable & verifiable behavior:** Measure memory usage, inspect structured logs, test failure/retry paths, and verify data counts and schemas.

---

## 🔄 Week-by-Week Curriculum & Data Lifecycle Flow

### Phase 1: Local Foundations & Memory Safety

#### Week 1: Memory-Efficient Streaming (`week1_streaming/`)

* **Core Concepts:** Python generators (`yield`), lazy iteration, recursive dictionary/JSON flattening, and memory profiling with `tracemalloc`.
* **Why It Matters in Data Engineering:** Loading large JSON, CSV, or JSONL files into a list or DataFrame at once can spike RAM and trigger Out-Of-Memory (`OOM`) crashes. Streaming records one at a time keeps memory usage nearly flat regardless of file size.
* **What You Build & Practice:** Stream records line-by-line using generators, flatten nested JSON fields into a consistent tabular structure, and benchmark peak memory usage under load.

---

### Phase 2: Resilient Extraction & Observability

#### Week 2: Resilient API Ingestion (`week2_api_ingestion/`)

* **Core Concepts:** HTTP client session management (`httpx`), exponential backoff with jitter (`tenacity`), retryable vs. non-retryable error classification, pagination loops, `.jsonl` output persistence, and structured JSON logging (`structlog`).
* **Why It Matters in Data Engineering:** External APIs drop connections, time out, enforce rate limits (`429`), and suffer temporary server outages (`5xx`). Blindly retrying client errors (`400`, `404`) wastes time, while `print()` statements are hard to search or aggregate in production log systems.
* **What You Build & Practice:** Fetch paginated records safely with timeouts and bounded retries, log structured events (`level`, `timestamp`, `event`, context fields), and persist extracted records cleanly to `.jsonl`.

---

### Phase 3: High-Performance Storage & Analytics

#### Week 3: Columnar Transformation & DuckDB (`week3_polars_duckdb/`)

* **Core Concepts:** Lazy evaluation (`pl.LazyFrame`), query optimization (predicate and projection pushdown), columnar storage with Apache Parquet, Zstd compression, Hive partitioning, and analytical SQL querying with embedded DuckDB.
* **Why It Matters in Data Engineering:** Row-by-row Python loops are slow for aggregations and filtering, and uncompressed text files waste disk space and scan bandwidth. Columnar Parquet files with compression and partitioning let analytical engines read only the columns and partitions needed.
* **What You Build & Practice:** Transform ingested data with lazy Polars expressions, write Zstd-compressed Hive-partitioned Parquet files, and run analytical SQL queries directly against those files using DuckDB.

---

### Phase 4: Relational Warehousing & Idempotency

#### Week 4: High-Throughput Databases (`week4_postgres_loader/`)

* **Core Concepts:** Containerized PostgreSQL setup, staging tables, bulk loading (`COPY`), transactional integrity, and idempotent upserts (`INSERT ... ON CONFLICT DO UPDATE`).
* **Why It Matters in Data Engineering:** Pipelines fail mid-run and get re-executed. If a load isn't idempotent, retries create duplicate rows or corrupt metrics. Row-by-row `INSERT` statements are also far slower than bulk staging loads followed by set-based merges.
* **What You Build & Practice:** Spin up PostgreSQL, bulk-load data into a staging table, and merge clean records into target tables idempotently so re-running a batch produces a consistent state.

---

### Phase 5: Data Contracts & Quality Guardrails

#### Week 5: Data Contracts & Validation (`week5_data_contracts/`)

* **Core Concepts:** Schema and runtime validation with Pydantic v2, type coercion/strictness rules, Dead Letter Queues (`dead_letter_queue.jsonl`), and automated unit/integration testing with `pytest`.
* **Why It Matters in Data Engineering:** Upstream APIs and partner feeds change field types, omit required keys, or send malformed values without warning. Catching bad records at the boundary—and routing them to a Dead Letter Queue instead of crashing or silently corrupting downstream tables—protects data reliability.
* **What You Build & Practice:** Define Pydantic v2 models for incoming records, separate valid records from invalid payloads into `dead_letter_queue.jsonl`, and write `pytest` tests covering valid data, schema violations, and edge cases.

---

### Phase 6: Scaling, Concurrency & Orchestration

#### Week 6: Asynchronous Concurrency (`week6_concurrency/`)

* **Core Concepts:** Asynchronous I/O (`asyncio`, `httpx.AsyncClient`), concurrency throttling with semaphores, and CPU-bound parallel execution with `ProcessPoolExecutor`.
* **Why It Matters in Data Engineering:** Making hundreds or thousands of network requests sequentially wastes time waiting on I/O, while unthrottled requests can overwhelm APIs or trigger rate limits. Meanwhile, heavy CPU work (like compression or serialization) can block an event loop if not offloaded to worker processes.
* **What You Build & Practice:** Fetch API pages concurrently with semaphore-controlled limits and offload CPU-heavy processing tasks to a `ProcessPoolExecutor`.

#### Week 7: Distributed Processing (`week7_pyspark/`)

* **Core Concepts:** Distributed data processing with PySpark, Catalyst query optimizer, execution plans (`explain()`), partitioning/shuffles, and broadcast joins (`F.broadcast()`).
* **Why It Matters in Data Engineering:** Once datasets outgrow a single machine's memory or compute capacity, work must be distributed across partitions and executors. Understanding Catalyst plans and shuffle costs—especially avoiding wide shuffles when joining a large table with a small dimension table—is essential for Spark performance and cost control.
* **What You Build & Practice:** Build PySpark transformations, inspect physical/logical execution plans, and optimize joins using broadcast hints where appropriate.

#### Week 8: CLI & Orchestration (`week8_orchestration/`)

* **Core Concepts:** Parameterized CLI interfaces (`Typer`), workflow orchestration (Dagster or Airflow), task dependencies, scheduled runs, retries, and historical backfills.
* **Why It Matters in Data Engineering:** Ad-hoc scripts run manually don't scale into reliable data products. Production pipelines need clear CLI entrypoints, explicit task dependencies, visibility into failures, and repeatable backfill workflows for historical date ranges.
* **What You Build & Practice:** Expose pipeline steps and parameters through a `Typer` CLI and wire the end-to-end flow into an orchestrator supporting schedules, retries, and backfills.

---

## 🛠️ Tech Stack & Tooling

* **Environment & Package Management:** `uv` (by Astral)
* **Code Quality & Linting:** `Ruff`
* **Data Engines & Storage:** Polars, PyArrow, DuckDB, PySpark, PostgreSQL
* **Validation & Testing:** Pydantic v2, Pytest
* **Observability:** `structlog`