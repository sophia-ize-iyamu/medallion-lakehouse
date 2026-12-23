# Medallion Lakehouse on Delta Lake

<p>
  <img alt="Python" height="28" src="https://img.shields.io/badge/Python-3776AB?logo=python&amp;logoColor=white&amp;style=plastic">
  <img alt="PySpark 4.3" height="28" src="https://img.shields.io/badge/PySpark%204.3-E25A1C?logo=apachespark&amp;logoColor=white&amp;style=plastic">
  <img alt="Delta Lake 4.5" height="28" src="https://img.shields.io/badge/Delta%20Lake%204.5-00ADD4?style=plastic">
  <img alt="Databricks Asset Bundle" height="28" src="https://img.shields.io/badge/Databricks%20Asset%20Bundle-FF3621?logo=databricks&amp;logoColor=white&amp;style=plastic">
  <img alt="pytest" height="28" src="https://img.shields.io/badge/pytest-30%20tests%20passing-2E7D32?logo=pytest&amp;logoColor=white&amp;style=plastic">
</p>

This is a medallion lakehouse built with PySpark and open-source Delta Lake. It runs on a laptop over 1 month of New York City yellow taxi trips: 2,964,624 rows from January 2024. In bronze, the source files are stored as delivered. In silver, every trip is typed and checked against 14 rules, and rows that fail a drop rule are written to a quarantine table. Gold is a star schema with 3 business aggregates.

I found 3 root causes by profiling the bronze rows, and I confirmed each one over the full month. All 140,162 rows with 5 null columns are Flex Fare trips, payment type 0 in the TLC data dictionary. Vendor 1 puts the congestion surcharge and airport fee inside `extra` and also reports them in their own columns. So 675,956 of its totals differ from the sum of their parts. All 35,504 negative totals are from vendor 2. 30,672 of them match a positive trip with the same times and zones and the opposite total.

38,497 rows (1.3%) failed a drop rule and were quarantined, and 2,926,127 were kept in silver. Each gold aggregate adds up to the 2,895,461 trips left once reversed trips are removed. Every gold column built from the data is linked to its bronze columns in a lineage file. With a broadcast join, I cut a 2-join query's median time from 4.45 s to 1.90 s. All 30 pytest tests pass.

<img alt="Figure 1. Process flow: TLC source files, SHA-256 check, bronze, quality gates with a quarantine branch, silver, the gold star schema and 3 aggregates, with row counts. A lower panel draws the 7-task graph of the Databricks job." src="figures/fig1_process.svg" width="100%">

*Figure 1: Process flow with the row counts of 1 run, and the task graph that Databricks Workflows or the local runner executes.*

## Data

- **Source:** the NYC Taxi and Limousine Commission (TLC) yellow taxi trip records for January 2024, and the TLC taxi zone lookup.
- **Manifest:** `data/manifest.json` has each file's URL, size and SHA-256, the data dictionary version and the licence terms.
- **Licence:** the TLC publishes the trip records as NYC open data. The AWS Open Data Registry lists the licence as the City of New York terms of use.
- **Download:** run `src/download_data.py` to download both files and check each hash. The data isn't in this repository.

## Layers

**Bronze** tables contain the Parquet columns with their source names and types, and the zone lookup stays as strings. 4 columns are added at each load: the file name, the file's SHA-256, a batch id and the load time. A file whose hash is already in the table is skipped, so no rows are added on a rerun.

In **silver**, each column is 1 SQL expression over bronze columns, listed in `TRIP_COLUMNS` in `src/lakehouse/silver.py`. The same list is used for the select and for the lineage. The conforming steps:

- Names become snake case, and `Airport_fee` becomes `airport_fee`. Money becomes `DECIMAL(10,2)`, ids become `INT` and `store_and_fwd_flag` becomes a boolean.
- A `trip_id` is the SHA-256 of all 19 source columns, and exact duplicates are dropped on it. The January file had 0 exact duplicates.
- When a total equals its parts without the 2 surcharge columns, the surcharges are subtracted from `extra`. This changed 631,041 silver rows, and the source value is kept in `extra_reported`.
- A trip is flagged `is_reversed` when a negative row has the same vendor, times and zones and the same total with the opposite sign. 30,666 silver trips have the flag.

New rows are inserted with a Delta `MERGE` on `trip_id`, and the table is then compacted with `OPTIMIZE`. On a rerun of the same file, no rows are written.

**Gold** is a star schema. `fact_trip` has 1 row per silver trip, and the dimensions are zones, dates, payment types, vendors and rate codes. The labels for the last 3 are from the TLC data dictionary of November 5, 2026. Reversed trips are left out of the 3 aggregates:

- `agg_daily_zone_revenue`: trips, revenue, average fare, average distance and card tip rate by day and pickup zone.
- `agg_hourly_demand`: trips, average minutes and average speed by weekday and pickup hour.
- `agg_borough_flows`: trips, revenue, average fare and average minutes from each pickup borough to each dropoff borough.

<img alt="Table 1. Rows, files, size in MB, Delta versions and operations for the 14 tables of the run, from bronze trips_raw to the 3 gold aggregates." src="figures/table1_layers.svg" width="100%">

## Quality expectations

The rules use the 3 Delta Live Tables actions. They're defined in `trip_rules` in `src/lakehouse/silver.py`, and `src/lakehouse/expectations.py` has the code that applies them.

- `fail`: if any row fails, the run is stopped before a table is written, as with `expect_or_fail`.
- `drop`: the row is written to `silver.trips_quarantine` with the names of the rules it failed, in `failed_rules`.
- `expect`: the row is kept, and the rule name is added to its `dq_warnings` array.

A row passes a rule only when its constraint is true, so a null result counts as a failure. A row that fails 2 drop rules counts as dropped under each rule, and once in the quarantine total.

<img alt="Table 2. 14 rules with passed and failed counts on 2,964,624 rows. The 2 fail rules had 0 failures. The 5 drop rules dropped 18, 870, 16, 31 and 37,568 rows, 38,497 distinct rows in all. The expect rules flagged up to 140,162 rows." src="figures/table2_quality.svg" width="100%">

## Profiling and root causes

For each bronze column, I profiled nulls, minimum, maximum, distinct count and the 1st, 50th and 99th percentiles. I also counted 11 anomaly types by vendor. The code is in `src/lakehouse/profiling.py`, and the full profile is in `results/profile.json`.

<img alt="Table 3. Anomalies in the bronze trips with row counts and evidence: 140,162 null passenger counts, 761,838 totals that differ from the sum of parts, 35,504 negative totals, 18 pickups outside the month, 56 dropoffs before pickup, 31 distances over 200 miles and 31,527 trips in zone 264 or 265." src="figures/table3_profile.svg" width="100%">

The 3 root causes, with the evidence for each:

- **Flex Fare trips have 5 null columns.** `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge` and `Airport_fee` are null together in 140,162 rows. Every one of those rows has `payment_type` 0, which the TLC dictionary defines as a Flex Fare trip. None of the Flex Fare rows has any of the 5 set. In 125,088 of them, the total is $2.50 above the parts, the congestion surcharge amount.
- **Vendor 1 counts 2 surcharges twice.** 675,956 of vendor 1's 729,732 rows have a total that differs from the sum of its parts. 685,255 of its rows (93.9%) match the sum without the congestion surcharge and airport fee. So those 2 amounts are already in `extra`. Vendor 2 matches the full sum in 96.2% of its rows.
- **Negative totals are reversals.** All 35,504 negative totals are from vendor 2. 30,672 of them (86.4%) match a positive row with the same vendor, pickup time, dropoff time and zones, with the total's sign flipped. 21,406 are disputes, payment type 4.

After the surcharges are subtracted from `extra` in silver, 130,315 checked rows still have a total that differs from its parts, down from 761,838. Most of the rest are Flex Fare rows: in bronze, 125,088 Flex Fare totals are $2.50 above their parts.

<img alt="Figure 2. A vendor 1 JFK trip from January 17 drawn as a bronze row, the silver row and its gold aggregate row. Extra drops from 4.25 to 0.00, and the row has no warnings. Below it, a negative vendor 2 row is written to quarantine with amounts_not_negative, and its positive twin is kept in silver with is_reversed true." src="figures/fig2_row_journey.svg" width="100%">

*Figure 2: 1 trip followed through the layers, and 1 reversal pair, with the rules that fired.*

## Lineage and table history

`results/lineage.json` has 87 column edges from bronze to gold, with the field names of the OpenLineage column lineage facet. Each edge has 1 output column, its input columns and the SQL expression. Join keys, filters and group-by keys are listed per aggregate as indirect inputs. In `bronze_to_gold`, each of the 53 gold columns is resolved back to bronze. 47 of them have bronze sources, and the other 6 are the keys and labels of the 3 dictionary dimensions.

The edges are made from the same column lists as the tables. After the run, the lineage outputs of each of the 11 tables matched its Delta columns, with 0 missing and 0 extra.

<img alt="Table 5. Lineage of gold.agg_daily_zone_revenue: each gold column with its expression and the bronze columns it resolves to, such as revenue from trips_raw.total_amount and borough from zones_raw.Borough." src="figures/table5_lineage.svg" width="100%">

`results/history.json` has the Delta history of every table, with versions, operations, parameters and metrics. Storage paths are left out. For example, `silver.trips` has 3 versions: `WRITE` of the empty schema, `MERGE` of 2,926,127 rows and `OPTIMIZE` of 16 files into 1.

## Performance tuning

I wrote the silver trips into 4 tables with different layouts and timed 4 queries on them, in `src/lakehouse/tuning.py`. Each query had 1 untimed run and then 3 timed runs, and I kept the median. Files read and join operators are from Spark's SQL metrics, through the local Spark UI REST API. Each before and after pair returned the same rows.

- **OPTIMIZE compaction.** The trips were first written as 400 small files, the layout many small appends would leave. OPTIMIZE with a 16 MB target made 19 files. A query over the full month went from 1.50 s to 1.32 s.
- **Partitioning.** With the table partitioned by `pickup_date`, a 1-day query read 1 file instead of 19. The files read held 9.6 MB instead of 271.7 MB, and the median went from 0.94 s to 0.89 s.
- **Z-ORDER.** After `OPTIMIZE ZORDER BY (pu_location_id)`, a query for JFK pickups read 2 of 17 files, through Delta data skipping on file statistics. The median went from 0.82 s to 0.75 s.
- **Broadcast join.** The borough flow query joins the trips to the 265-row zone table twice. With broadcast joins turned off, Spark used 2 sort merge joins, and the median was 4.45 s. With the default threshold, the zone table was broadcast, and the median was 1.90 s.

File pruning cut the data read by 88.4% to 96.5%, but the medians fell by only 5.5% to 11.9%. A query that read 9.6 MB still took 0.89 s. So at this size, fixed planning and scheduling time is a large part of each query. A sort merge join shuffles and sorts the trip rows for each join, and a broadcast hash join doesn't. That change gave the largest gain.

<img alt="Figure 3. Medians and single runs in seconds before and after each change: OPTIMIZE compaction, partitioning by pickup date, Z-ORDER by pickup zone and a broadcast join." src="figures/fig3_tuning.svg" width="100%">

*Figure 3: Query time before and after each change, with files read.*

<img alt="Table 4. For each change: table files before and after, files read, median seconds before and after, the gain and whether the results matched." src="figures/table4_tuning.svg" width="100%">

## Orchestration

- `databricks.yml` is a Databricks Asset Bundle with `dev` and `prod` targets and variables for the catalog, folders and month.
- `resources/medallion_job.yml` has the job: 7 tasks on 1 job cluster, with the `depends_on` edges in Figure 1. Each task is a `spark_python_task` with `src/run_task.py` as its file.
- `workflows/medallion_job.json` is the same job in Jobs API 2.1 JSON, exported from the bundle with `src/export_job.py`.
- In `src/lakehouse/runner.py`, the same YAML file is loaded and the tasks are sorted by `depends_on`. Each task is run in 1 local Spark session. When a task fails, the tasks downstream of it are skipped, and the other branches still run.

With `--catalog`, each layer is a Unity Catalog schema and tables are read and written by name, such as `main.silver.trips`. I didn't deploy the bundle to a workspace, and I didn't run that code path. Only the local run in this README was executed.

## Windows file system shim

On Windows, Hadoop needs `winutils.exe` to set file permissions, and Spark 4.3 stopped at startup without it on this laptop. Instead of a downloaded binary, I wrote a small Hadoop file system class in `java/`. File reads and writes are the same as in `RawLocalFileSystem`, and the permission, owner and symlink calls are skipped. Run `src/windows_setup.py` to compile it with the JDK and to download the 2 Delta Lake jars from Maven Central with SHA-256 checks. On Linux, macOS and Databricks, the shim isn't used.

## Tests

The 30 pytest tests use 9 hand-made trips with known outcomes. They test each expectation action, typing and conforming, deduplication, the quarantine, reversal flags and idempotent reruns. Other tests check gold totals, dimension keys, lineage against the built tables, the task graph and hash checks.

## Limitations

- The data is 1 month of 1 taxi type. At this size, Spark's fixed planning and scheduling time is a large part of every query.
- The timings are from 1 laptop with an Intel Core i7-1165G7 and 64 GB of RAM, with 3 runs per query. Other machines and data sizes will give other numbers.
- OPTIMIZE targets 16 MB files here, so 1 month gives several files. Databricks uses larger targets by default.
- I didn't build the Unity Catalog step. The tables aren't registered in an open-source Unity Catalog server, and there's no grant example.
- The bundle and the catalog code path weren't deployed or run on Databricks.
- The surcharge fix is applied to every row whose total matches its parts without the 2 surcharges. 44 vendor 2 rows fit that pattern too, and I didn't check them one by one.
- Reversal flags need an exact match on vendor, times, zones and total. 4,832 negative rows had no positive twin, so their original trips aren't flagged.
- Flex Fare rows have a null congestion surcharge. When their total includes it, they fail `total_equals_parts` as a warning.

## Reproduce

```
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt
.venv/Scripts/python src/download_data.py --dest ../tlc
.venv/Scripts/python src/windows_setup.py --jars ../jars
export MEDALLION_JARS=../jars
.venv/Scripts/python -I -X utf8 src/run_pipeline.py --lake ../lake --source ../tlc --results results
.venv/Scripts/python -X utf8 -m pytest -q
.venv/Scripts/python src/export_job.py
.venv/Scripts/python -X utf8 make_figures.py
.venv/Scripts/python -X utf8 src/make_upload.py
```

The `windows_setup.py` and `MEDALLION_JARS` lines are for Windows without `HADOOP_HOME`, and they need a JDK 17 or later. Elsewhere, `delta-spark` fetches the Delta jars at the first run. In PowerShell, set the folder with `$env:MEDALLION_JARS = "../jars"`. On macOS and Linux, the interpreter is in `.venv/bin/`. The `-I` flag stops Python from importing code from the download folders. `make_figures.py` draws every figure and table from the JSON files in `results/`.
