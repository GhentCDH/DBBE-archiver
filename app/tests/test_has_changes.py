"""
Tests for the check that decides whether a new version goes to Zenodo.

They need no network, no Postgres and no Elasticsearch: the "published" file is
a small database made here, and the Zenodo download is replaced by reading it
from disk. From the root of the repository:

    python -m unittest app.tests.test_has_changes -v

To compare two real exports, also offline:

    OLD_SQLITE=old.sqlite NEW_SQLITE=new.sqlite python -m unittest app.tests.test_has_changes -v
"""
import contextlib
import io
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

from app import zenodo_upload

SCHEMA = """
CREATE TABLE occurrence (id INTEGER PRIMARY KEY, incipit TEXT, public_comment TEXT, completion_date_floor TEXT);
CREATE TABLE verses (id INTEGER PRIMARY KEY, occurrence_id INTEGER, text TEXT, order_in_occurrence INTEGER);
CREATE TABLE genre (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE occurrence_genre (occurrence_id INTEGER, genre_id INTEGER, PRIMARY KEY (occurrence_id, genre_id));
CREATE TABLE identification (id INTEGER PRIMARY KEY, catalogue TEXT, catalogue_id TEXT, entity_type TEXT, entity_id INTEGER);
CREATE TABLE location (id INTEGER PRIMARY KEY, name TEXT, historical_name TEXT, parent_id INTEGER);
CREATE TABLE phd (id INTEGER PRIMARY KEY, title TEXT, city INTEGER);
CREATE TABLE roles (id INTEGER PRIMARY KEY, name TEXT, created TEXT, modified TEXT);
"""
ROWS = [
    "INSERT INTO occurrence VALUES (1, 'ἡ βίβλος ἥδε', NULL, '1001-01-01')",
    "INSERT INTO occurrence VALUES (2, 'ὥσπερ ξένοι', 'a comment', '1101-01-01')",
    "INSERT INTO verses VALUES (10, 1, 'ἡ βίβλος ἥδε', 0)",
    "INSERT INTO verses VALUES (11, 2, 'ὥσπερ ξένοι χαίροντες', 0)",
    "INSERT INTO genre VALUES (1, 'Scribe-related epigram')",
    "INSERT INTO genre VALUES (2, 'Text-related epigram')",
    "INSERT INTO occurrence_genre VALUES (1, 1)",
    "INSERT INTO occurrence_genre VALUES (2, 2)",
    "INSERT INTO identification VALUES (1, 'rgk', '1.101', 'person', 42)",
    "INSERT INTO identification VALUES (2, 'vgh', '143.K', 'person', 42)",
    "INSERT INTO location VALUES (1, 'Greece', NULL, NULL)",
    "INSERT INTO location VALUES (2, 'Ghent', NULL, NULL)",
    "INSERT INTO location VALUES (3, 'Vienna', NULL, NULL)",
    "INSERT INTO phd VALUES (20, 'A thesis', 2)",
    "INSERT INTO phd VALUES (21, 'Another thesis', 3)",
    "INSERT INTO roles VALUES (4, 'Scribe', '2016-01-01', '2016-01-01')",
    "INSERT INTO roles VALUES (100, 'Subject', '2026-09-21T06:00:00', '2026-09-21T06:00:00')",
]


class FakeResponse:
    """The part of requests.Response that the check uses."""

    def __init__(self, path):
        self.path = path

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=8192):
        with open(self.path, "rb") as f:
            while chunk := f.read(chunk_size):
                yield chunk


def check(old_path, new_path):
    """Run has_changes with a local file as the published version. Returns (result, log)."""
    log = io.StringIO()
    with mock.patch.object(zenodo_upload, "get_latest_sqlite_url", return_value="https://zenodo.invalid/file"), \
            mock.patch.object(zenodo_upload.requests, "get", return_value=FakeResponse(old_path)), \
            contextlib.redirect_stdout(log):
        return zenodo_upload.has_changes(new_path, "123", {}), log.getvalue()


class HasChangesTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name
        self.old = self.build("old.sqlite", ROWS)

    def build(self, name, rows, *changes):
        path = os.path.join(self.folder, name)
        conn = sqlite3.connect(path)
        conn.executescript(SCHEMA)
        for statement in [*rows, *changes]:
            conn.execute(statement)
        conn.commit()
        conn.close()
        return path

    def assert_changed(self, *changes, table=None):
        result, log = check(self.old, self.build("new.sqlite", ROWS, *changes))
        self.assertTrue(result, "this change was not noticed")
        if table:
            self.assertIn(table, log, "the log does not name the changed table")

    def assert_same(self, new):
        result, log = check(self.old, new)
        self.assertFalse(result, f"reported a change where there is none:\n{log}")

    # ---------------------------------------------- no new version needed
    def test_identical(self):
        self.assert_same(self.build("new.sqlite", ROWS))

    def test_rows_in_another_order(self):
        # Without a primary key order to hide behind: the link table.
        links = [r for r in ROWS if "occurrence_genre" in r]
        self.assert_same(self.build("new.sqlite", [r for r in ROWS if r not in links] + links[::-1]))

    def test_renumbered_identifications(self):
        # identification.id is handed out by SQLite, in order of insertion.
        self.assert_same(self.build("new.sqlite", ROWS,
                                    "UPDATE identification SET id = id + 100"))

    def test_renumbered_cities(self):
        # Cities of PhDs and varia get the next free location.id.
        self.assert_same(self.build("new.sqlite", ROWS,
                                    "UPDATE location SET id = 99 WHERE id = 2", "UPDATE location SET id = 2 WHERE id = 3",
                                    "UPDATE location SET id = 3 WHERE id = 99",
                                    "UPDATE phd SET city = 5 - city"))

    def test_export_time_of_made_up_roles(self):
        # "Subject" and "Content" do not exist in Postgres. The export makes
        # them, with the current time as created and modified (common.py).
        self.assert_same(self.build("new.sqlite", ROWS,
                                    "UPDATE roles SET created = '2026-09-28T06:00:00', modified = '2026-09-28T06:00:00' WHERE id = 100"))

    # -------------------------------------------------- new version needed
    def test_first_upload(self):
        with mock.patch.object(zenodo_upload, "get_latest_sqlite_url", return_value=None), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertTrue(zenodo_upload.has_changes(self.old, "123", {}))

    def test_added_record(self):
        self.assert_changed("INSERT INTO genre VALUES (3, 'Reader-related epigram')", table="genre")

    def test_deleted_record(self):
        self.assert_changed("DELETE FROM occurrence_genre WHERE occurrence_id = 2", table="occurrence_genre")

    def test_corrected_verse(self):
        self.assert_changed("UPDATE verses SET text = 'ὥσπερ ξένοι χαίρουσι' WHERE id = 11", table="verses")

    def test_corrected_accent(self):
        self.assert_changed("UPDATE verses SET text = 'ἡ βιβλος ἥδε' WHERE id = 10", table="verses")

    def test_changed_date(self):
        self.assert_changed("UPDATE occurrence SET completion_date_floor = '1051-01-01' WHERE id = 1", table="occurrence")

    def test_comment_filled_in(self):
        self.assert_changed("UPDATE occurrence SET public_comment = 'new' WHERE id = 1", table="occurrence")

    def test_comment_emptied(self):
        self.assert_changed("UPDATE occurrence SET public_comment = NULL WHERE id = 2", table="occurrence")

    def test_one_added_one_deleted(self):
        self.assert_changed("DELETE FROM genre WHERE id = 2", "INSERT INTO genre VALUES (3, 'Reader-related epigram')", table="genre")

    def test_link_moved_to_another_genre(self):
        self.assert_changed("UPDATE occurrence_genre SET genre_id = 1 WHERE occurrence_id = 2", table="occurrence_genre")

    def test_changed_identification(self):
        self.assert_changed("UPDATE identification SET catalogue_id = '1.102' WHERE id = 1", table="identification")

    def test_renamed_role(self):
        self.assert_changed("UPDATE roles SET name = 'Copyist' WHERE id = 4", table="roles")

    def test_changed_city(self):
        self.assert_changed("UPDATE phd SET city = 3 WHERE id = 20", table="phd")

    def test_duplicate_identification(self):
        # A plain EXCEPT, without counting rows, would miss this.
        self.assert_changed("INSERT INTO identification VALUES (3, 'rgk', '1.101', 'person', 42)", table="identification")

    def test_removed_column(self):
        self.assert_changed("ALTER TABLE occurrence DROP COLUMN public_comment", table="occurrence")

    def test_new_table(self):
        self.assert_changed("CREATE TABLE tag (id INTEGER PRIMARY KEY, name TEXT)", table="tag")

    def test_removed_table(self):
        self.assert_changed("DROP TABLE phd", table="phd")

    # ------------------------------------------------------- side effects
    def test_leaves_the_new_file_alone(self):
        new = self.build("new.sqlite", ROWS, "UPDATE verses SET text = 'x' WHERE id = 11")
        with open(new, "rb") as f:
            before = f.read()
        check(self.old, new)
        with open(new, "rb") as f:
            self.assertEqual(before, f.read())


@unittest.skipUnless(os.getenv("OLD_SQLITE") and os.getenv("NEW_SQLITE"), "set OLD_SQLITE and NEW_SQLITE to compare two real exports")
class RealExportsTest(unittest.TestCase):
    def test_compare(self):
        result, log = check(os.environ["OLD_SQLITE"], os.environ["NEW_SQLITE"])
        print(f"\n{log}changes: {result}")


if __name__ == "__main__":
    unittest.main()
