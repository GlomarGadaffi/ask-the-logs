"""Checks that ddl/*.sql and the schemas in sources.py agree. Stdlib only, no GCP access.

    python tests/test_ddl.py

This compares names, types and column order. It does not prove BigQuery accepts the DDL.
"""

import pathlib
import re
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from sources import SOURCE_CATALOG  # noqa: E402

CLUSTERABLE = {"STRING", "INT64", "BOOL", "TIMESTAMP"}
# ddl/mirkwood.sql leaves partitioning to the owner; see its header.
UNPARTITIONED = {"mirkwood.emission_events"}


def catalog_tables(prompt: str) -> dict[str, list[tuple[str, str]]]:
    """Map 'dataset.table' to [(column, type)] from a domain_prompt SCHEMA section."""
    tables: dict[str, list[tuple[str, str]]] = {}
    columns = None
    for line in prompt[prompt.index("SCHEMA —"):].splitlines():
        if m := re.match(r"SCHEMA — dataset: (\w+), table: (\w+)", line):
            columns = tables.setdefault(f"{m[1]}.{m[2]}", [])
        elif m := re.match(r"Table: (\w+\.\w+)", line):
            columns = tables.setdefault(m[1], [])
        elif re.match(r"(Views|DOMAIN NOTES|METADATA KEYS)", line):
            break
        elif m := re.match(r"  (\w+)\s+([A-Z][A-Z0-9]+)\b", line):
            columns.append((m[1], m[2]))
    return tables


def ddl_tables(sql: str) -> dict[str, dict]:
    """Map 'dataset.table' to its columns, partition column and cluster columns."""
    sql = re.sub(r"--.*", "", sql)
    tables = {}
    for m in re.finditer(r"CREATE TABLE IF NOT EXISTS `([\w.]+)` \((.*?)\n\)(.*?);", sql, re.S):
        partition = re.search(r"PARTITION BY DATE\((\w+)\)", m[3])
        cluster = re.search(r"CLUSTER BY ([\w, ]+)", m[3])
        tables[m[1]] = {
            "columns": [
                (c[1], c[2])
                for c in re.finditer(r"^  `?(\w+)`?\s+([A-Z][A-Z0-9]+)\b", m[2], re.M)
                if c[1] != "PRIMARY"
            ],
            "partition": partition[1] if partition else None,
            "cluster": re.split(r",\s*", cluster[1].strip()) if cluster else [],
        }
    return tables


def catalog_views(prompt: str) -> dict[str, list[str]]:
    """Map 'dataset.view' to its columns, for views whose columns the prompt lists."""
    views: dict[str, list[str]] = {}
    m = re.search(r"^Views \(pre-built\):\n(.*?)^DOMAIN NOTES", prompt, re.S | re.M)
    for v in re.finditer(r"^  (\w+\.\w+)\s+—.*\n((?:      .*\n)+)", m[1] if m else "", re.M):
        views[v[1]] = re.findall(r"\w+", v[2])
    return views


def ddl_views(sql: str) -> dict[str, list[str]]:
    """Map 'dataset.view' to its output column names."""
    sql = re.sub(r"--.*", "", sql)
    views = {}
    for m in re.finditer(r"CREATE OR REPLACE VIEW `([\w.]+)` AS\s+SELECT\n(.*?)\nFROM ", sql, re.S):
        body, n = m[2], 1
        while n:  # drop (...) and [...] so only top-level commas are left
            body, n = re.subn(r"\([^()]*\)|\[[^\[\]]*\]", "", body)
        views[m[1]] = [re.findall(r"\w+", item)[-1] for item in body.split(",")]
    return views


CATALOG = {t: c for s in SOURCE_CATALOG.values() for t, c in catalog_tables(s.domain_prompt).items()}
DDL = {
    path.stem: ddl_tables(path.read_text(encoding="utf-8"))
    for path in sorted((ROOT / "ddl").glob("*.sql"))
}
DDL_TABLES = {t: spec for tables in DDL.values() for t, spec in tables.items()}


class DdlTests(unittest.TestCase):
    def test_views_have_the_catalog_columns(self):
        catalog = {v: c for s in SOURCE_CATALOG.values() for v, c in catalog_views(s.domain_prompt).items()}
        ddl = {}
        for path in (ROOT / "ddl").glob("*.sql"):
            ddl.update(ddl_views(path.read_text(encoding="utf-8")))
        self.assertEqual(set(catalog), {"meshnarc.recent_nodes", "meshnarc.messages", "meshnarc.positions"})
        self.assertEqual(ddl, catalog)

    def test_same_tables(self):
        self.assertEqual(set(DDL_TABLES), set(CATALOG))

    def test_same_columns_types_and_order(self):
        for table, columns in CATALOG.items():
            with self.subTest(table=table):
                self.assertTrue(columns)
                self.assertEqual(DDL_TABLES[table]["columns"], columns)

    def test_file_creates_the_dataset_it_is_named_for(self):
        for dataset, tables in DDL.items():
            with self.subTest(dataset=dataset):
                sql = (ROOT / "ddl" / f"{dataset}.sql").read_text(encoding="utf-8")
                self.assertIn(f"\nCREATE SCHEMA IF NOT EXISTS {dataset};", sql)
                self.assertEqual({t.split(".")[0] for t in tables}, {dataset})

    def test_partition_and_cluster_columns_are_usable(self):
        for table, spec in DDL_TABLES.items():
            with self.subTest(table=table):
                types = dict(spec["columns"])
                if table not in UNPARTITIONED:
                    self.assertEqual(types.get(spec["partition"]), "TIMESTAMP")
                self.assertLessEqual(len(spec["cluster"]), 4)
                for column in spec["cluster"]:
                    self.assertIn(types.get(column), CLUSTERABLE, column)


if __name__ == "__main__":
    unittest.main()
