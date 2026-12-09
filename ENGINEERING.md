# Engineering walkthrough

## Reproduce the comparison

Use the [README setup](README.md) to start the bundled demo and run the checks.

Run the 480–600 sample interval against clustered and shuffled Parquet files. Compare full scan and pruning evidence under identical filters.

## Verify the result

The time-clustered layout reads two of 24 row groups and returns the same 120 matching rows and 80,820 Wh as the full scan. For the 540–660 interval, choose North and cluster by site to read one row group and recover the same 40 North readings as the full scan. The decision table identifies each group excluded by site bounds.

## Explain the tradeoff

Row-group bounds prove exclusion when they do not overlap the predicate. A wide group may still contain few matching rows. Separate row-group work saved from timing noise and storage effects.
