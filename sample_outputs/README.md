# Sample outputs

Real reports of finished runs in the `cold_final` experiment (full NASA Jul95 + Aug95 data,
3,461,613 records, 1 malformed, batch size 500000, cold mode). Nothing here is edited by hand.

| pipeline | run id | text report | HTML report |
|---|---|---|---|
| mapreduce | 18 | report_mapreduce_run18.txt | report_mapreduce_run18.html |
| pig | 19 | report_pig_run19.txt | report_pig_run19.html |
| hive | 20 | report_hive_run20.txt | report_hive_run20.html |
| mongodb | 21 | report_mongodb_run21.txt | report_mongodb_run21.html |

How they were made (from the app directory, after `source conf/env.sh`), with the run id
taken from `python -m logetl runs`:

    python -m logetl report --run-id 18 > sample_outputs/report_mapreduce_run18.txt
    python -m logetl report --run-id 18 --full --html sample_outputs/report_mapreduce_run18.html > /dev/null

The text file is the default report (first 15 batch rows and Q1/Q3 rows). The HTML page is
written with `--full`, so it holds every Q1/Q2/Q3 row. Both are drawn from the same database
query, so the numbers agree. Open the HTML file in any browser; it needs no other files.
