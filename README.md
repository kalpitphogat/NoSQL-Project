# Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics

DAS 839 NoSQL Systems, end-semester project.

One tool runs the **same** ETL and analytics workload on the NASA HTTP web server logs (July and
August 1995) with any one of four execution backends, loads the aggregated results into
PostgreSQL, and reports them together with the execution metadata.

| Pipeline    | Where the parsing and aggregation run                         |
|-------------|----------------------------------------------------------------|
| `mapreduce` | Hadoop MapReduce jobs written in Java                          |
| `pig`       | Pig Latin scripts (MapReduce mode on YARN)                     |
| `hive`      | HiveQL statements (MapReduce execution engine on YARN)         |
| `mongodb`   | MongoDB aggregation pipelines (`$regexFind`, `$group`, `$out`) |

The Python controller only orchestrates: it cuts the raw input into batches, hands each batch to
the selected engine, copies the engine's result rows into PostgreSQL and measures the time.
It never parses, filters or aggregates log data.

## Architecture

```
            python -m logetl  (menu / CLI)
                      |
                 controller  (logetl/runner.py)  -- starts the clock, allocates run_id
                      |
                  batcher    (logetl/batcher.py) -- N raw lines per batch, bytes unchanged
                      |
     +-----------+----+------+-----------+
     |           |           |           |
 mapreduce      pig        hive       mongodb      (logetl/backends/*, one interface)
     |           |           |           |
     |   per batch:  raw lines -> structured records (+ malformed side store, counted)
     |   after last batch:  Q1, Q2, Q3 inside the engine
     +-----------+----+------+-----------+
                      |
                   loader    (logetl/db.py)      -- one transaction, then the clock stops
                      |
                 PostgreSQL  (sql/schema.sql)
                      |
                  reporter   (logetl/report.py, logetl/compare.py) -- reads PostgreSQL only
```

## Repository layout

```
conf/        env.sh (paths, ports), hive-site template
logetl/      controller, batcher, loader, reporter, comparison, backends, parsing spec (spec.py)
pipelines/   mapreduce/ (Java), pig/ (*.pig), hive/ (*.hql); the MongoDB pipelines are in
             logetl/backends/mongodb.py
sql/         schema.sql  (relational reporting schema)
scripts/     install_stack.sh, start_services.sh, stop_services.sh, run_experiment.sh
tests/       reference.py (independent plain-Python check, used for testing only)
```

## Setup (once)

Needs Linux, JDK 8, Hadoop 3.3.6 (pseudo-distributed) and conda. Everything else is installed in
user space, without root:

```bash
# expected layout:  <ET_HOME>/app = this repository,  <ET_HOME>/opt/jdk8,  <ET_HOME>/opt/hadoop-3.3.6
bash scripts/install_stack.sh       # Pig 0.18.0, Hive 3.1.3, MongoDB 7.0, PostgreSQL 16, dataset
source conf/env.sh
bash pipelines/mapreduce/build.sh   # builds logetl-mr.jar
bash scripts/start_services.sh      # Hadoop, PostgreSQL, MongoDB, Hive metastore, schema
```

The dataset is downloaded from the official location and only decompressed.

## Usage

```bash
source conf/env.sh
python -m logetl                                   # interactive menu: choose the pipeline
python -m logetl run --pipeline hive --batch-size 500000 --report
python -m logetl report --run-id 7                 # results + execution metadata from PostgreSQL
python -m logetl report --pipeline pig --full      # latest run of a pipeline, all rows
python -m logetl runs                              # list of runs
python -m logetl compare --batch-size 500000       # runtime table + result equivalence check
bash scripts/run_experiment.sh 500000              # all four pipelines with one batch size
python tests/reference.py --check 7 8 9 10         # check stored runs against the reference
```

## Parsing rules (identical in all pipelines)

Defined once in `logetl/spec.py`; the controller passes the same two regular expressions to every
engine.

* A line is well-formed iff it fully matches
  `host ident user [dd/Mon/yyyy:hh:mm:ss +zzzz] "request" status bytes`.
  Any other line is **malformed**: it is counted, stored in a side store of the engine and
  reported; it is never dropped silently.
* `log_date` and `log_hour` are taken from the timestamp as written in the log (no time-zone
  conversion).
* `bytes` = `-` is treated as 0.
* The request is split into `http_method`, `resource_path`, `protocol_version`. If the protocol is
  missing it is NULL. If the request does not have the form `METHOD path [protocol]`, method and
  protocol are NULL and the whole request string is the resource path.
* Error request: status code 400 to 599.
* `error_rate` = errors / total, rounded half-up to 6 decimals with integer arithmetic.
* Top 20: `request_count` descending, ties broken by `resource_path` ascending.

## Batching

* Batch size = number of input log records per batch. The two files are read as one stream.
* Batch IDs start at 1; the last, smaller batch is a valid batch.
* Per batch the engine ingests the raw lines and parses them into its structured store.
* The three queries run in the engine after the last batch, because distinct-host counts and the
  global top 20 cannot be derived from per-batch results.
* Result rows carry `batch_id` = the last batch included; the `batches` table has one row per batch.
* Average batch size = total records / number of non-empty batches.

## Runtime

Measured from the moment the tool starts reading the input until the results are committed in
PostgreSQL. Download, installation and report rendering are not included.
