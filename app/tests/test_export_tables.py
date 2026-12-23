import contextlib
import importlib
import io
import os
import sqlite3
import subprocess
import sys
import tempfile
import unicodedata
import unittest
from pathlib import Path
from unittest import mock

from app import init_db, zenodo_upload
from app.common import execute_many_with_normalization
from app.migrations.migrate_bibliographies.insert_phds import resolve_location
from app.migrations.migrate_occurrences import insert_occurrences
from app.migrations.migrate_types.insert_types import order_related_types

references = importlib.import_module("app.migrations.migrate_bibliographies.link_bibliographies_to_bibsubjects")
ROOT = Path(__file__).resolve().parents[2]


class FakePostgres:
    def __init__(self, *results):
        self.results = list(results)

    def execute(self, query, params=None):
        self.current = self.results.pop(0)

    def fetchall(self):
        return self.current


class ExportTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = os.path.join(folder.name, "export.sqlite")
        with mock.patch.object(init_db, "get_db_connection", self.connect), \
                contextlib.redirect_stdout(io.StringIO()):
            init_db.create_base_tables()
        self.conn, self.cursor = self.connect()
        self.addCleanup(self.conn.close)

    def connect(self):
        conn = sqlite3.connect(self.path, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        return conn, conn.cursor()

    def columns(self, table):
        return [row[1] for row in self.conn.execute(f"PRAGMA table_info({table})")]


class TablesTest(ExportTest):
    def test_journal_tables(self):
        self.assertEqual(self.columns("journal"), ["id", "title", "title_sort_key"])
        self.assertEqual(self.columns("journal_issue"),
                         ["id", "journal_id", "year", "number", "volume", "forthcoming", "series"])

    def test_same_tables_in_every_run(self):
        code = ("import sqlite3; from unittest import mock; from app import init_db\n"
                "conn = sqlite3.connect(':memory:')\n"
                "keep = mock.Mock(wraps=conn); keep.close = lambda: None\n"
                "with mock.patch.object(init_db, 'get_db_connection', lambda: (keep, conn.cursor())):\n"
                "    init_db.create_base_tables()\n"
                "print([r[0] for r in conn.execute('SELECT sql FROM sqlite_master')])")
        runs = [subprocess.Popen([sys.executable, "-c", code], cwd=ROOT, stdout=subprocess.PIPE, text=True,
                                 env={**os.environ, "PYTHONHASHSEED": str(seed)}) for seed in range(4)]
        outputs = [run.communicate()[0] for run in runs]
        self.assertTrue(all(run.returncode == 0 for run in runs))
        self.assertIn("journal_issue", outputs[0])
        self.assertEqual(len(set(outputs)), 1)


class ReferencesTest(ExportTest):
    def link(self, *rows):
        postgres = FakePostgres(rows, [(5, "book")])
        with mock.patch.object(references, "get_db_connection", self.connect), \
                mock.patch.object(references, "get_postgres_connection", lambda: (mock.Mock(), postgres)), \
                mock.patch.dict(os.environ, {"PUBLIC_RELEASE": "true"}):
            references.link_bibliographies_to_bibsubjects()

    def test_every_reference_is_kept(self):
        self.conn.execute("INSERT INTO manuscript (id) VALUES (1)")
        self.conn.execute("INSERT INTO book (id) VALUES (5)")
        self.link((70, 5, 1, "manuscript", "206", None, None, None, "note"),
                  (71, 5, 1, "manuscript", "355", "356", None, None, None))
        self.assertEqual(self.conn.execute("SELECT * FROM manuscript_book ORDER BY id").fetchall(),
                         [(70, 1, 5, 206, None, None, None, None), (71, 1, 5, 355, 356, None, None, None)])

    def test_link_tables_keep_foreign_keys(self):
        targets = {row[2] for row in self.conn.execute("PRAGMA foreign_key_list(manuscript_book)")}
        self.assertEqual(targets, {"manuscript", "book"})


class RelationsTest(ExportTest):
    def test_kind_of_occurrence_relation(self):
        postgres = FakePostgres([(1, 2, insert_occurrences.VERSE_RELATED), (1, 2, insert_occurrences.TYPE_RELATED)])
        self.assertEqual(insert_occurrences.preload_related_occurrence(postgres), {"1": [("2", 0), ("2", 1)]})

    def test_relations_to_missing_occurrences_are_deleted(self):
        self.conn.execute("CREATE TABLE occurrence_related_occurrence "
                          "(occurrence_id INTEGER, related_occurrence_id INTEGER, relation_definition_id INTEGER)")
        self.conn.execute("INSERT INTO occurrence (id) VALUES (1), (2)")
        self.conn.execute("INSERT INTO occurrence_related_occurrence VALUES (1, 2, 0), (1, 99, 0), (98, 2, 1)")
        insert_occurrences.delete_relations_to_missing_occurrences(self.cursor)
        self.assertEqual(self.conn.execute("SELECT * FROM occurrence_related_occurrence").fetchall(), [(1, 2, 0)])

    def test_direction_of_type_relations(self):
        self.assertEqual(order_related_types(9, 3, "Is part of"), (9, 3))
        self.assertEqual(order_related_types(3, 9, "Consists of"), (3, 9))
        self.assertEqual(order_related_types(9, 3, "Same cycle"), (3, 9))


class NormalizationTest(ExportTest):
    def test_many_rows(self):
        decomposed = unicodedata.normalize("NFD", "Études")
        execute_many_with_normalization(self.cursor, "INSERT INTO book (id, title) VALUES (?, ?)", [(1, decomposed)])
        self.assertEqual(self.conn.execute("SELECT title FROM book").fetchall(), [("Études",)])

    def test_city_is_not_added_twice(self):
        cities = {}
        first = resolve_location(self.cursor, cities, "Liège")
        self.assertEqual(resolve_location(self.cursor, cities, unicodedata.normalize("NFD", "Liège")), first)


class PublishedFileTest(unittest.TestCase):
    def url(self, *names):
        response = mock.Mock()
        response.json.return_value = {"files": [{"key": n, "links": {"self": f"url of {n}"}} for n in names]}
        with mock.patch.object(zenodo_upload.requests, "get", return_value=response):
            return zenodo_upload.get_latest_sqlite_url("1", {}, "dbbe_archive.sqlite")

    def test_other_sqlite_files_are_ignored(self):
        self.assertEqual(self.url("export_data.sqlite", "dbbe_archive.sqlite"), "url of dbbe_archive.sqlite")
        self.assertIsNone(self.url("export_data.sqlite"))


if __name__ == "__main__":
    unittest.main()
