import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from querycore import compare, generate_fixture


ROOT = Path(__file__).resolve().parents[1]


class QueryTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory(prefix="coldquery-")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def fixture(self, layout, *, statistics=True):
        path = self.folder / (layout + ".parquet")
        generate_fixture(path, layout, statistics=statistics)
        return path

    def reference(self, path, start, end):
        rows = pq.read_table(path, columns=["event_minute", "energy_wh"]).to_pylist()
        matches = [row["energy_wh"] for row in rows if start <= row["event_minute"] < end]
        return len(matches), sum(matches)

    def assert_equal_result(self, report, reference):
        self.assertTrue(report["equal"])
        for scan in ("full", "pruned"):
            self.assertEqual((report[scan]["matches"], report[scan]["energyWh"]), reference)
        self.assertEqual(report["pruned"]["groupsRead"], sum(group["scan"] for group in report["groups"]))
        self.assertEqual(report["pruned"]["rowsRead"], sum(group["rows"] for group in report["groups"] if group["scan"]))

    def test_clustered_fixture_reads_only_intersecting_groups(self):
        path = self.fixture("clustered")
        report = compare(path, 480, 600, layout="clustered")
        self.assertEqual(report["full"]["groupsRead"], 24)
        self.assertEqual(report["full"]["rowsRead"], 1440)
        self.assertEqual(report["pruned"]["groupsRead"], 2)
        self.assertEqual(report["pruned"]["rowsRead"], 120)
        scanned = [group for group in report["groups"] if group["scan"]]
        self.assertEqual([(group["minMinute"], group["maxMinute"]) for group in scanned], [(480, 539), (540, 599)])
        self.assert_equal_result(report, self.reference(path, 480, 600))

    def test_shuffle_has_same_matches_with_more_overlapping_groups(self):
        clustered = self.fixture("clustered")
        shuffled = self.fixture("shuffled")
        expected = self.reference(clustered, 480, 600)
        self.assertEqual(self.reference(shuffled, 480, 600), expected)
        report = compare(shuffled, 480, 600, layout="shuffled")
        self.assertGreater(report["pruned"]["groupsRead"], 2)
        self.assert_equal_result(report, expected)

    def test_missing_statistics_are_scanned_conservatively(self):
        path = self.fixture("clustered", statistics=False)
        report = compare(path, 480, 600)
        self.assertEqual(report["full"]["groupsRead"], report["pruned"]["groupsRead"])
        self.assertTrue(all(group["scan"] and group["minMinute"] is None and group["maxMinute"] is None for group in report["groups"]))
        self.assert_equal_result(report, self.reference(path, 480, 600))

    def test_window_excludes_its_end_and_rejects_reversed_ranges(self):
        path = self.fixture("clustered")
        report = compare(path, 539, 540)
        self.assertEqual(report["pruned"]["groupsRead"], 1)
        self.assertEqual(report["pruned"]["matches"], 1)
        self.assert_equal_result(report, self.reference(path, 539, 540))
        with self.assertRaises(ValueError):
            compare(path, 600, 480)

    def test_custom_scan_sums_large_integers_and_skips_null_readings(self):
        path = self.folder / "custom.parquet"
        maximum = 2 ** 63 - 1
        table = pa.table({
            "event_minute": pa.array([10, 11, 12, None, 18], type=pa.int32()),
            "site": ["North"] * 5,
            "energy_wh": pa.array([maximum, maximum, None, 42, 50], type=pa.int64()),
        })
        pq.write_table(table, path, row_group_size=2)
        report = compare(path, 10, 18)
        self.assert_equal_result(report, (3, 2 * maximum))

    def test_public_cli_round_trip(self):
        path = self.folder / "clustered.parquet"

        def run(*arguments):
            completed = subprocess.run(
                [sys.executable, str(ROOT / "app.py"), *arguments],
                capture_output=True, text=True, encoding="utf-8", cwd=ROOT, timeout=20,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            return completed.stdout

        run("generate", str(path), "--layout", "clustered")
        report = json.loads(run("compare", str(path), "480", "600"))
        self.assert_equal_result(report, self.reference(path, 480, 600))

    def test_site_predicate_eliminates_groups_independently_of_time(self):
        path = self.folder / "multi-column.parquet"
        pq.write_table(pa.table({
            "event_minute":[10,11,10,11,40,41],
            "site":["East","East","North","North","North","North"],
            "energy_wh":[8,9,10,11,12,13],
        }), path, row_group_size=2)
        report = compare(path, 10, 12, site="North")
        self.assert_equal_result(report, (2,21))
        self.assertEqual([group["skipReason"] for group in report["groups"]], ["site",None,"time"])

    def test_site_match_without_statistics_falls_back_to_row_filter(self):
        path = self.fixture("clustered", statistics=False)
        report = compare(path, 480, 600, site="North")
        self.assert_equal_result(report, (40, sum(80 + index * 73 % 1200 for index in range(480,600,3))))
        self.assertEqual(report["pruned"]["groupsRead"],24)

    def test_site_clustering_preserves_results_and_reduces_group_reads(self):
        clustered = compare(self.fixture("clustered"), 540, 660, site="North")
        site_ordered = compare(self.fixture("site-clustered"), 540, 660, site="North")
        self.assert_equal_result(site_ordered,(clustered["full"]["matches"],clustered["full"]["energyWh"]))
        self.assertEqual(site_ordered["pruned"]["groupsRead"],1)
        self.assertEqual(sum(group["skipReason"]=="site" for group in site_ordered["groups"]),2)


if __name__ == "__main__":
    unittest.main()
