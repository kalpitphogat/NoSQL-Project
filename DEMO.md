# Demo script (5 to 8 minutes)

All commands run from the repository folder after `source conf/env.sh`. Slow engines (Pig, Hive,
MapReduce) are shown from runs finished before the recording; only MongoDB is run live. Every
member speaks at least once, with names shown on screen and cameras on; suggested split in
brackets.

## 0. Intro (0:00 - 0:40) [member 1]
Show the Mermaid diagram in `README.md`.
Say: one tool, four engines (Pig, MapReduce, Hive, MongoDB), same parsing rules and same three
queries. The Python code only cuts the input into batches, starts the engine, copies the result
rows into PostgreSQL and measures time. It never parses or aggregates.

## 1. Environment check (0:40 - 1:10) [member 1]
```bash
python -m logetl doctor
```
Say: this only reads. It lists binaries and versions, the four service ports, the two dataset
files with their sizes, free disk and the Python modules. Every line is OK.

## 2. Pipeline selection and one live cold run (1:10 - 3:00) [member 2]
```bash
python -m logetl
```
The menu lists the four pipelines (1 pig, 2 mapreduce, 3 mongodb, 4 hive). Type `3` and Enter
(mongodb), then `500000` and Enter as the batch size. The run takes about a minute; answer Enter
(`Y`) to "show the report of this run now?", then type `q` to leave the menu.
Say: cold means the whole ETL from the raw files. Point at the metadata block: pipeline, batch
size, number of batches, average batch size, valid and malformed records, per-stage times,
runtime from reading the input to the commit in PostgreSQL. Then the Q1, Q2 and Q3 tables.
Say: one line is malformed; it is counted and kept in a side store, never dropped.

## 3. Command line and the stored rows (3:00 - 3:30) [member 2]
```bash
python -m logetl run --pipeline hive --batch-size 500000 --dry-run
```
Say: the input is read as one stream of both files, 3,461,613 records, cut into batches of
500000 records; the last batch is smaller. The dry run starts nothing. The menu run above is the
same as `python -m logetl run --pipeline mongodb --batch-size 500000 --report` (scripts also pass
`--experiment-id` and `--repeat-no`).
Show the committed rows directly in PostgreSQL (use the run id printed by the menu run for N):
```bash
psql -h 127.0.0.1 -p $ET_PG_PORT -d $ET_PG_DB -c "SELECT run_id, pipeline_name, batch_size, runtime_seconds, valid_records, malformed_records FROM runs WHERE run_id=N"
psql -h 127.0.0.1 -p $ET_PG_PORT -d $ET_PG_DB -c "SELECT resource_path, request_count FROM q2_top_resources WHERE run_id=N ORDER BY request_count DESC LIMIT 5"
```

## 4. Warm run (3:30 - 4:30) [member 3]
```bash
python -m logetl run --pipeline mongodb --batch-size 1000000 --save-snapshot --refresh --experiment-id demo
python -m logetl run --pipeline mongodb --batch-size 1000000 --mode warm --experiment-id demo --report
python -m logetl snapshot list
```
Say: the cold run keeps the parsed data as a snapshot; the warm run reuses it, so "records
through the parser" is 0 and only the queries run. Warm is reported separately from the cold
benchmark. The demo uses batch size 1000000 so that `--refresh` never replaces the 500000
snapshots behind the `warm_final` runs of the report.

## 5. Reports: text and HTML (4:30 - 5:30) [member 3]
```bash
python -m logetl runs
python -m logetl report --run-id N --html report_runN.html
```
`N` is a run id from the list (use a finished `cold_final` run of Pig, Hive or MapReduce for the
slow engines). Open `report_runN.html` in the browser and scroll: same metadata and tables, one
file, no other files needed. Also show `sample_outputs/`.

## 6. Same results in every engine (5:30 - 6:45) [member 4]
```bash
python -m logetl compare --batch-size 500000
python scripts/equivalence_table.py --experiment-id cold_final
```
Say: compare checks row by row in SQL (EXCEPT both ways) that all four engines stored identical
Q1, Q2 and Q3 rows and the same record and malformed counts. The table shows row counts and a
hash per engine for every batch size and repeat, and the verdict per group.

## 7. Tests (6:45 - 7:30) [member 4]
```bash
python -m pytest tests/test_oracle.py tests/test_spec_regex.py tests/test_batcher.py tests/test_checks.py tests/test_report_html.py -q
```
Say: parser vectors are checked against an independent plain-Python oracle; the complete suite
(`python -m pytest tests`) also runs all four engines on a synthetic fixture and takes about 40
minutes, so it is not run live. Its last full result is in `evidence/pytest_final.log`.

## 8. Close (7:30 - 8:00) [all]
Each member says one sentence about their part. Point to the report PDF for the benchmark
discussion.
