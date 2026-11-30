# LogETL Console

A web UI for the live demo of the DAS 839 multi-pipeline ETL tool. It runs the project's own
command line (`python -m logetl ...`) on the GPU box, streams each command's output live, and reads
the stored results straight from PostgreSQL (read-only). Only these fixed commands can be started, and
every parameter is checked:

| Page | What it runs or reads |
|---|---|
| Environment | `python -m logetl doctor`, the quick pytest subset |
| Run pipeline | `python -m logetl run --pipeline P --batch-size N [--mode warm --experiment-id demo]` with a live stepper, batch table, query table and the raw output; **Stop** sends Ctrl+C |
| Run history / report | tables `runs`, `batches`, `query_runs`, `q1_daily_traffic`, `q2_top_resources`, `q3_hourly_errors` (the SQL used is shown in the report); **Create HTML report** runs `python -m logetl report --run-id N --html ...` and opens it in your browser |
| Compare engines | `python -m logetl compare --batch-size N` (or `--run-ids`), `python scripts/equivalence_table.py --experiment-id cold_final` |
| Snapshots & warm runs | table `snapshots`, `python -m logetl snapshot list`, a warm run from a snapshot |

Only one command runs at a time. The UI also warns when somebody else's run is in progress on the
machine.

It needs nothing new on the server: Python 3.8+ standard library and psycopg2, which logetl already
uses. There are no external web files (CDNs, fonts), so the page also works offline.

## Start (once, on the GPU box)

The console is committed here as `webui/`. On the GPU box, do **not** `git pull` it into `app/` just
for the demo: that changes the code version stored with new runs (the video names `d87c295`). Copy the
folder **next to** `app/` instead. An uncommitted copy inside `app/` would make the code version read
`-dirty`, and the console warns about that at start-up.

```powershell
# from a checkout of this repository on the laptop
scp -r webui sem8@172.16.121.36:nosql_et/
```

On the GPU box:

```bash
cd ~/nosql_et/app && source conf/env.sh && export TMPDIR=~/nosql_et/tmp
nohup python ~/nosql_et/webui/server.py --port 8765 > ~/nosql_et/tmp/webui.log 2>&1 &
cat ~/nosql_et/tmp/webui.log          # LogETL Console on http://127.0.0.1:8765 ...
```

It binds to 127.0.0.1 only, so nobody else on the shared machine can reach it. If port 8765 is
taken, use another port, for example `--port 8780`, and use the same port in the tunnel below.

## Open (on every laptop)

```powershell
ssh -N -L 8765:127.0.0.1:8765 sem8@172.16.121.36      # leave this window open
```

Then open <http://localhost:8765> in Chrome or Edge. The top bar must show **PostgreSQL connected**,
the host name and the code version. For the recording: full screen (F11), zoom 110 %.

## Stop

```bash
pkill -f nosql_et/webui/server.py
```

HTML reports made from the UI are written to `~/nosql_et/tmp/webui_reports/`.

## Offline preview (rehearsal only)

Use this to click through the UI on a laptop without Hadoop or PostgreSQL. It replays recorded
benchmark runs from the repository, and a **Mock data** chip shows in the top bar. Never use it in the
video.

```powershell
# from the repository root; it reads evidence/ and sample_outputs/
python webui\server.py --mock
```
