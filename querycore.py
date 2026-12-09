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
LAYOUTS = ("clustered", "shuffled", "site-clustered")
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
        raise ValueError("Choose a time-clustered, shuffled, or site-clustered layout.")
    minutes = list(range(MINUTES))
    if layout == "shuffled":
        Random(731).shuffle(minutes)
    elif layout == "site-clustered":
        minutes.sort(key=lambda minute: (minute % len(SITES), minute))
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


def _bounds(chunk):
    stats = chunk.statistics
    return (stats.min, stats.max) if stats is not None and stats.has_min_max else (None, None)


def _groups(parquet: pq.ParquetFile, start: int, end: int, site: str | None) -> list[dict]:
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
    site_column = schema.get_field_index("site")
    groups = []
    decoded_bytes = 0
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        minute_chunk = group.column(minute_column)
        decoded_bytes += minute_chunk.total_uncompressed_size + group.column(energy_column).total_uncompressed_size
        if site is not None:
            decoded_bytes += group.column(site_column).total_uncompressed_size
        if decoded_bytes > MAX_DECODED_BYTES:
            raise ValueError("The projected columns must fit within 128 MiB before compression.")
        low, high = _bounds(minute_chunk)
        # A group may overlap the filter even if no actual row matches it.
        site_low, site_high = _bounds(group.column(site_column)) if site is not None else (None, None)
        if low is not None and high is not None and (low >= end or high < start):
            reason = "time"
        elif site is not None and site_low is not None and site_high is not None and not site_low <= site <= site_high:
            reason = "site"
        else:
            reason = None
        groups.append({"index": index, "rows": group.num_rows, "minMinute": low, "maxMinute": high,
                       "minSite": site_low, "maxSite": site_high, "scan": reason is None, "skipReason": reason})
    return groups


def _scan(parquet: pq.ParquetFile, groups: list[dict], start: int, end: int, site: str | None) -> dict[str, int]:
    report = {"groupsRead": 0, "rowsRead": 0, "matches": 0, "energyWh": 0}
    columns = PROJECTED if site is None else (*PROJECTED, "site")
    for group in groups:
        # Read and filter one actual group at a time. No row group is counted without a read.
        batch = parquet.read_row_group(group["index"], columns=columns, use_threads=False)
        minutes = batch.column("event_minute")
        mask = pc.and_(pc.greater_equal(minutes, start), pc.less(minutes, end))
        if site is not None:
            mask = pc.and_kleene(mask, pc.equal(batch.column("site"), site))
        matches = batch.filter(mask)
        # Decimal retains the exact integer sum even when group totals exceed int64.
        total = pc.sum(pc.cast(matches.column("energy_wh"), pa.decimal128(38, 0))).as_py()
        report["groupsRead"] += 1
        report["rowsRead"] += batch.num_rows
        report["matches"] += matches.num_rows
        report["energyWh"] += int(total) if total is not None else 0
    return report


def compare(path: Path, start: int, end: int, layout: str = "custom", *, site: str | None = None) -> dict:
    """Run both scans without sharing decoded data and return comparable metrics."""
    if type(start) is not int or type(end) is not int or not -MAX_MINUTE <= start < end <= MAX_MINUTE:
        raise ValueError("Choose integer minute bounds with start < end, between -1,000,000,000 and 1,000,000,000.")
    if site is not None and (not isinstance(site, str) or not 1 <= len(site) <= 64 or not site.isprintable()):
        raise ValueError("Use a site name of 1–64 printable characters.")
    path = Path(path)
    _check_file(path)
    # Each scenario uses identical projection and filter over its own file handle.
    with closing(pq.ParquetFile(path)) as parquet:
        groups = _groups(parquet, start, end, site)
        full = _scan(parquet, groups, start, end, site)
    with closing(pq.ParquetFile(path)) as parquet:
        pruned = _scan(parquet, [group for group in groups if group["scan"]], start, end, site)
    return {
        "layout": layout, "start": start, "end": end, "site": site, "groups": groups, "full": full, "pruned": pruned,
        "equal": all(full[name] == pruned[name] for name in ("matches", "energyWh")),
    }
