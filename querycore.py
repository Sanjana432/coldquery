"""Compare full Parquet scans with explicit row-group pruning."""

from contextlib import closing
from pathlib import Path
from random import Random

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

MINUTES = 1440
GROUP_SIZE = 60
DEFAULT_START = 480
DEFAULT_END = 600
LAYOUTS = ("clustered", "shuffled")
PROJECTED = ("event_minute", "energy_wh")
SITES = ("North", "Central", "South")
MAX_FILE_BYTES = 64 * 1024 * 1024
MAX_DECODED_BYTES = 128 * 1024 * 1024
MAX_ROWS = 1_000_000
MAX_GROUPS = 1024
MAX_MINUTE = 1_000_000_000


def generate_fixture(path: Path, layout: str = "clustered", *, statistics: bool = True) -> None:
    """Write one day of deterministic telemetry to a new Parquet file."""
    if layout not in LAYOUTS:
        raise ValueError("Choose a clustered or shuffled layout.")
    minutes = list(range(MINUTES))
    if layout == "shuffled":
        Random(731).shuffle(minutes)
    table = pa.table({
        "event_minute": pa.array(minutes, type=pa.int32()),
        "site": [SITES[minute % len(SITES)] for minute in minutes],
        "energy_wh": pa.array((80 + minute * 73 % 1200 for minute in minutes), type=pa.int64()),
    })
    with Path(path).open("xb") as stream:
        try:
            pq.write_table(table, stream, row_group_size=GROUP_SIZE, write_statistics=statistics)
        except BaseException:
            stream.close()
            Path(path).unlink(missing_ok=True)
            raise


def _check_file(path: Path) -> None:
    if not path.is_file():
        raise ValueError("Choose a local Parquet file.")
    if path.stat().st_size > MAX_FILE_BYTES:
        raise ValueError("Parquet files must fit within 64 MiB.")


def _groups(parquet: pq.ParquetFile, start: int, end: int) -> list[dict]:
    metadata = parquet.metadata
    if metadata.num_rows > MAX_ROWS or metadata.num_row_groups > MAX_GROUPS:
        raise ValueError("Use at most 1,000,000 rows and 1,024 row groups.")
    schema = parquet.schema_arrow
    if (
        set(schema.names) != {"event_minute", "site", "energy_wh"}
        or len(schema.names) != 3
        or not pa.types.is_signed_integer(schema.field("event_minute").type)
        or not pa.types.is_signed_integer(schema.field("energy_wh").type)
        or not pa.types.is_string(schema.field("site").type)
    ):
        raise ValueError("Expected event_minute and energy_wh signed integers, plus a string site column.")
    minute_column = schema.get_field_index("event_minute")
    energy_column = schema.get_field_index("energy_wh")
    groups = []
    decoded_bytes = 0
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        minute_chunk = group.column(minute_column)
        decoded_bytes += minute_chunk.total_uncompressed_size + group.column(energy_column).total_uncompressed_size
        if decoded_bytes > MAX_DECODED_BYTES:
            raise ValueError("The two projected columns must fit within 128 MiB before compression.")
        stats = minute_chunk.statistics
        low, high = (stats.min, stats.max) if stats is not None and stats.has_min_max else (None, None)
        # A group may overlap the filter even if no actual row matches it.
        scan = low is None or high is None or (low < end and high >= start)
        groups.append({"index": index, "rows": group.num_rows, "minMinute": low, "maxMinute": high, "scan": scan})
    return groups


def _scan(parquet: pq.ParquetFile, groups: list[dict], start: int, end: int) -> dict[str, int]:
    report = {"groupsRead": 0, "rowsRead": 0, "matches": 0, "energyWh": 0}
    for group in groups:
        # Read and filter one actual group at a time. No row group is counted without a read.
        batch = parquet.read_row_group(group["index"], columns=PROJECTED, use_threads=False)
        minutes = batch.column("event_minute")
        mask = pc.and_(pc.greater_equal(minutes, start), pc.less(minutes, end))
        matches = batch.filter(mask)
        # Decimal retains the exact integer sum even when group totals exceed int64.
        total = pc.sum(pc.cast(matches.column("energy_wh"), pa.decimal128(38, 0))).as_py()
        report["groupsRead"] += 1
        report["rowsRead"] += batch.num_rows
        report["matches"] += matches.num_rows
        report["energyWh"] += int(total) if total is not None else 0
    return report


def compare(path: Path, start: int, end: int, layout: str = "custom") -> dict:
    """Run both scans without sharing decoded data and return comparable metrics."""
    if type(start) is not int or type(end) is not int or not -MAX_MINUTE <= start < end <= MAX_MINUTE:
        raise ValueError("Choose integer minute bounds with start < end, between -1,000,000,000 and 1,000,000,000.")
    path = Path(path)
    _check_file(path)
    # Each scenario uses identical projection and filter over its own file handle.
    with closing(pq.ParquetFile(path)) as parquet:
        groups = _groups(parquet, start, end)
        full = _scan(parquet, groups, start, end)
    with closing(pq.ParquetFile(path)) as parquet:
        pruned = _scan(parquet, [group for group in groups if group["scan"]], start, end)
    return {
        "layout": layout, "start": start, "end": end, "groups": groups, "full": full, "pruned": pruned,
        "equal": all(full[name] == pruned[name] for name in ("matches", "energyWh")),
    }
