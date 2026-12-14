# Pulsestream-pipeline
Containerized financial data pipeline with Airflow, Docker and MySQL 

# PulseStream — Self-Running Financial Data Pipeline

A containerised ETL pipeline that generates synthetic financial transactions,
loads them safely into MySQL, and verifies every batch — orchestrated by Apache
Airflow and started with a single Docker Compose command.

Built as a hands-on Data Engineering project to practise orchestration,
idempotent loading, transaction safety, and container networking.

---

## Table of contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Project structure](#project-structure)
- [Design decisions & trade-offs](#design-decisions--trade-offs)
- [Known limitations & next steps](#known-limitations--next-steps)
- [What I learned](#what-i-learned)

---

## Architecture
Airflow Scheduler (every 5 minutes)
│
▼
generate_data ──► load_to_mysql ──► verify_load
(500 rows CSV) (delete + insert) (count check)
│ │ │
▼ ▼ ▼
data/.csv MySQL: finance_db COUNT() == 500?
transactions


The system runs as six Docker containers, deliberately split into two databases:

| Container | Role |
|---|---|
| `mysql` | **Output database** — the pipeline's data lands here (port 3307) |
| `postgres` | **Airflow metadata** — run history, task states, users (internal only) |
| `airflow-init` | One-shot: migrates the DB and creates the admin user, then exits |
| `airflow-webserver` | Airflow UI (port 8080) |
| `airflow-scheduler` | Decides when tasks run |
| `phpmyadmin` | Browser UI for MySQL (port 8081) |

Keeping the two databases separate means the pipeline's data can be reset or
wiped without touching Airflow's own state.

---

## Tech stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.10.5 (`LocalExecutor`) |
| Output database | MySQL 8.0 |
| Airflow metadata DB | PostgreSQL 15 |
| Data generation | Python 3.11 + Faker |
| Containerisation | Docker Compose |
| DB browsing | phpMyAdmin 5 |

---

## How it works

The DAG `financial_data_pipeline` runs every 5 minutes and executes three
dependent tasks:

1. **`generate_data`** — creates 500 realistic fake transactions and writes them
   to a CSV. Each row gets a UUID primary key, a type-specific amount range, a
   weighted status (92% completed / 5% pending / 3% failed), and a shared
   `batch_id` derived from the Airflow run timestamp (`ts_nodash`).

2. **`load_to_mysql`** — reads the CSV, creates the table if missing, **deletes
   any rows with this `batch_id`**, inserts the new rows with `executemany`, and
   commits — all inside a single transaction. If anything fails, it rolls back.
   A retry therefore replaces the batch instead of duplicating it (**idempotent**).

3. **`verify_load`** — counts rows in MySQL for this `batch_id` and raises an
   error if the count doesn't match what was loaded. A data-quality gate, not an
   assumption.

Tasks pass information (the batch ID and CSV path) through Airflow's **XCom**
system, and the dependency chain is expressed simply by passing one task's
return value into the next.

---

## Quick start

```bash
git clone https://github.com/victorusman245/pulsestream-pipeline.git
cd pulsestream-pipeline
cp .env.example .env      # edit values if you like
docker compose up -d --build

Then open:
Service	URL	Credentials
Airflow UI	http://localhost:8080	admin / admin
phpMyAdmin	http://localhost:8081	finance_user / finance_pass
MySQL (direct)	localhost:3307	finance_user / finance_pass

Trigger the DAG once (▶ in the Airflow UI) or wait 5 minutes for the schedule.
Verify the data landed:

docker compose exec mysql mysql -ufinance_user -pfinance_pass finance_db \
  -e "SELECT COUNT(*) FROM transactions;"

  To stop everything (keep data):
  docker compose down

  To stop and delete all data (fresh start):
  docker compose down -v

  Project structure
  financial-pipeline/
├── docker-compose.yml           # defines all six containers
├── Dockerfile                   # custom Airflow image (adds Faker, PyMySQL)
├── requirements.txt             # pinned Python dependencies
├── .env.example                 # template for environment variables
├── .gitignore                   # excludes .env, CSVs, __pycache__
├── dags/
│   └── financial_pipeline_dag.py  # the three-task DAG
├── include/
│   └── generator.py             # synthetic transaction generator
└── data/                        # generated CSV files (gitignored)

Design decisions & trade-offs

    Two databases. Postgres is Airflow's private memory; MySQL is the output.
    Separating them means data can be reset without breaking orchestration.

    Idempotency via batch_id. Every row carries the run's timestamp. The load
    task deletes by batch_id before inserting, inside a transaction, so Airflow
    retries are safe.

    LocalExecutor. Simple, single-machine, ideal for learning. At scale, you'd
    move to CeleryExecutor or KubernetesExecutor.

    Healthchecks + depends_on: service_healthy. Airflow waits until MySQL and
    Postgres actually accept connections, avoiding the "started before DB ready"
    race condition.

    Parameterised SQL. %s placeholders with executemany prevent SQL
    injection and are far faster than row-by-row inserts.

    Pinned dependency versions (faker==33.1.0, pymysql==1.1.1) for
    reproducible builds.

    Docker Compose YAML anchor (x-airflow-common) avoids repeating identical
    settings across the three Airflow services (DRY).

Known limitations & next steps

    MySQL grows by 500 rows every 5 minutes (~144k/day). Production would need
    partitioning or a retention policy.

    Secrets live in a plaintext .env. Production would use a secrets manager
    (Docker secrets, AWS Secrets Manager, HashiCorp Vault).

    No alerting on task failure — production would add email/Slack callbacks via
    on_failure_callback.

    Synthetic data only — the generator would be swapped for a real source
    (Kafka, a REST API, or a database extract).

    No automated tests for the DAG or generator yet; pytest + Airflow's DagBag
    would be the next addition.

What I learned

    How Airflow passes data between tasks via XCom, and how the task dependency
    chain is built by passing one task's return value into the next.

    How to debug a container that exits with code 1 — root-caused an Airflow
    metadata DB failure to the environment variable name
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN needing double underscores, not
    single.

    Why transactions and idempotent loads matter when a retry could duplicate data.

    Why bind mounts and named volumes behave differently across container
    restarts, and how .env values flow into containers.

    How Docker Compose networking lets containers reach each other by service
    name (mysql, postgres) rather than localhost.