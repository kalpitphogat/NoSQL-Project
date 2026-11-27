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

## Team and contributions

| Member | Roll number | Contribution |
|---|---|---|
| Kalpit | BT2024093 | Phase 1 base: logetl package, Hive/Pig/MapReduce/MongoDB pipelines, first report |
| Cheruku Sri Charan Reddy | BT2024143 | Stack setup and service scripts, environment checks, run schema and database layer, runner/CLI with manifests and snapshots, core tests |
| Arnav Jain | BT2024233 | Warm-mode snapshots in the engine backends, pipeline fixes, reference oracle and cross-engine tests, benchmark matrix runner |
| D Sree Teja | BT2024160 | Run comparison and HTML reports, table and plot scripts, final evidence, report, README and demo guide |

Final code: commit `9517a8e`. The benchmark runs were made on this code just before it was committed, so the runs table stores the code version as `bbe69cb-dirty`.

## Quickstart

Assumes the stack is installed (see Setup below) and the commands run from the repository folder.

```bash
source conf/env.sh
bash scripts/start_services.sh                 # Hadoop, PostgreSQL, MongoDB (safe to repeat)
python -m logetl doctor                        # read-only check: OK/FAIL per line, exit 1 on any FAIL

# one pipeline, cold (full ETL from the raw files) with the report printed afterwards
python -m logetl run --pipeline mongodb --batch-size 500000 --experiment-id demo --repeat-no 1 --report

# cold vs warm: the cold run keeps the parsed data as a snapshot, the warm run reuses it
# (if a snapshot for this pipeline and batch size exists, the cold run stops; add --refresh to rebuild it)
python -m logetl run --pipeline mongodb --batch-size 1000000 --save-snapshot
python -m logetl run --pipeline mongodb --batch-size 1000000 --mode warm --report

# reports from PostgreSQL: text on screen, plus one self-contained HTML page
python -m logetl runs
python -m logetl report --run-id N --html report_runN.html      # N = id printed by the run, see `runs`

# are all engines equivalent? (needs one run per pipeline with the same batch size)
python -m logetl compare --batch-size 500000
python scripts/equivalence_table.py --experiment-id cold_final     # markdown table, per batch size and repeat

# tests: fast unit tests, then the complete suite (starts all four engines, about 40 minutes)
python -m pytest tests/test_oracle.py tests/test_spec_regex.py tests/test_batcher.py tests/test_checks.py tests/test_report_html.py -q
python -m pytest tests -q
```

Example reports of finished full-data runs are in `sample_outputs/`. A walk-through for the demo
video is in `DEMO.md`.

## Architecture

```mermaid
flowchart LR
    A[Input logs<br/>NASA Jul95 + Aug95] --> B[Batcher<br/>N records per batch]
    B --> C{Chosen engine}
    C --> C1[Pig]
    C --> C2[MapReduce]
    C --> C3[Hive]
    C --> C4[MongoDB]
    C1 & C2 & C3 & C4 --> D[Parsed records<br/>+ Q1, Q2, Q3 results]
    D --> E[(PostgreSQL)]
    E --> F[Report<br/>text / HTML]
    E --> G[Compare<br/>equivalence table]
```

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
logetl/      controller, batcher, loader, reporter, comparison, doctor, backends, parsing spec (spec.py)
pipelines/   mapreduce/ (Java), pig/ (*.pig), hive/ (*.hql); the MongoDB pipelines are in
             logetl/backends/mongodb.py
sql/         schema.sql  (relational reporting schema)
scripts/     install_stack.sh, start_services.sh, stop_services.sh, run_experiment.sh,
             run_matrix.sh (full benchmark), equivalence_table.py, export_tables.py (report tables)
tests/       pytest suite; oracle.py and reference.py are independent plain-Python parsers
sample_outputs/  text and HTML reports of finished runs
report/      report.tex, generated tables and figures, report.pdf
evidence/    full pytest log (pytest_final.log); compare outputs of the 12 cold_final and 3 warm_final
             groups, equivalence table, reference check of runs 18-21, CSV of runs and query_runs
DEMO.md      demo script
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
python -m logetl doctor                            # check binaries, services, data files, disk, modules
python -m logetl run --pipeline hive --batch-size 500000 --report
python -m logetl run --pipeline pig --save-snapshot            # cold run, keeps the parsed data
                                                               # (add --refresh if the snapshot exists)
python -m logetl run --pipeline pig --mode warm                # reuses the snapshot, no parsing
python -m logetl run --pipeline hive --dry-run                 # check arguments and input only
python -m logetl report --run-id 18                # results + execution metadata from PostgreSQL
python -m logetl report --run-id 18 --html r18.html # same content also as one HTML page
python -m logetl report --pipeline pig --full      # latest run of a pipeline, all rows
python -m logetl runs                              # list of runs
python -m logetl compare --batch-size 500000       # runtime table + result equivalence check
python -m logetl snapshot list                     # parsed snapshots kept by the engines
bash scripts/run_experiment.sh 500000              # all four pipelines with one batch size
bash scripts/run_matrix.sh 3                       # report benchmark: 4 sizes x 3 repeats, then warm
python scripts/equivalence_table.py --experiment-id cold_final   # per-group match table (markdown)
python tests/reference.py --check 18 19 20 21      # check stored runs against the reference
```

Cold mode is the benchmark: the whole ETL from the raw files. Warm mode reopens the engine's own
parsed snapshot and only runs the queries; it is reported separately and never mixed into cold
numbers.

## Parsing rules (identical in all pipelines)

Defined once in `logetl/spec.py`; the controller passes the same two regular expressions to every
engine.

* A line is well-formed iff it fully matches
  `host ident user [dd/Mon/yyyy:hh:mm:ss +zzzz] "request" status [bytes]` (bytes is optional).
  Any other line is **malformed**: it is counted, stored in a side store of the engine and
  reported; it is never dropped silently.
* `log_date` and `log_hour` are taken from the timestamp as written in the log (no time-zone
  conversion).
* A `bytes` field that is missing or `-` is treated as 0.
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
* `run --scope both` also stores Q1-Q3 of every single batch (`scope = 'batch'`);
  `report --run-id N --scope batch` shows them. The benchmark runs use the default global scope.
* Average batch size = total records / number of non-empty batches.

## Runtime

Measured from the moment the tool starts reading the input until the results are committed in
PostgreSQL. Download, installation and report rendering are not included.
