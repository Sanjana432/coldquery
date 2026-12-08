# ColdQuery

ColdQuery shows how the physical order of data affects a filtered Parquet scan. It runs a full scan and a statistics-pruned scan of the same energy readings, then compares the exact matching row count and total energy.

## Run the workbench

Use Python 3.12. Install the pinned PyArrow release, then start the loopback server.

~~~sh
python -m pip install -r requirements.txt
python app.py serve
~~~

Open [the local workbench](http://127.0.0.1:8203/). Start with minutes 480 through 599 in the clustered dataset. Both scans find 120 rows totaling 80,820 Wh. The full scan reads all 24 row groups, while the pruned scan reads two. Switch to the shuffled dataset and keep the same time window. The count and total stay the same. Pruning reads all 24 groups because their ranges overlap the window.

## Run from the command line

~~~sh
python app.py generate clustered.parquet --layout clustered
python app.py generate shuffled.parquet --layout shuffled
python app.py compare clustered.parquet 480 600
python app.py compare shuffled.parquet 480 600
~~~

Use `--no-stats` when generating a fixture to see how the comparison handles missing metadata.

You can compare a local Parquet file with signed integer `event_minute` and `energy_wh` columns and a string `site` column. A null minute does not match. A matching row with null energy counts as a match and contributes zero watt-hours. The command accepts up to 1,000,000 rows and 1,024 groups. Files must fit within 64 MiB, and the two projected columns within 128 MiB before compression. Generating a fixture requires a new destination.

## How the scans work

The synthetic dataset contains one reading per minute across a single day. The clustered layout writes readings in order. The shuffled layout deterministically mixes the same rows before writing. PyArrow writes 24 Parquet row groups with 60 rows each.

Queries use a half-open interval `[start, end)`. Both scans project `event_minute` and `energy_wh`, apply the same minute filter, then count matching rows and sum integer watt-hours across all sites. The optimized scan reads row-group metadata and skips a group if its maximum minute is earlier than the start, or its minimum minute is at or after the end. A group with missing min/max is read. [Apache Arrow Parquet documentation](https://arrow.apache.org/docs/python/parquet/parquet.html#inspecting-the-parquet-file-metadata)

The report counts selected row groups and the rows they contain. Those work counts stay comparable when the operating system caches the file. The workbench uses a single Parquet file per scan and one filter column.

## Checks

~~~sh
python -m unittest discover -s tests -v
node --check web/app.js
~~~

The tests write actual Parquet files and calculate a separate reference result from the decoded data. They cover clustered and shuffled layouts, missing statistics, interval boundaries, and the CLI. The GitHub workflow also exercises the dashboard and loopback API.
