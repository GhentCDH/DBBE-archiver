"""
Tests that private comments never reach the public file.
No network, Postgres or Elasticsearch needed. From the root of the repository:

    python -m unittest app.tests.test_public_release -v

To try it on a real export (the file itself is only read):

    REAL_SQLITE=dbbe_archive.sqlite python -m unittest app.tests.test_public_release -v
"""
import contextlib
import importlib
import io
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from app import zenodo_upload
from app.public_release import find_private_columns, make_public_copy

# The package exports a function with the same name as this module.
linking = importlib.import_module("app.migrations.migrate_bibliographies.link_bibliographies_to_bibsubjects")

SECRET = "PRIVATE: ask the library first"


def quiet():
    return contextlib.redirect_stdout(io.StringIO())


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.working = self.folder / "dbbe_archive.sqlite"
        conn = sqlite3.connect(self.working)
        conn.executescript(f"""
            CREATE TABLE occurrence (id INTEGER PRIMARY KEY, incipit TEXT, public_comment TEXT, private_comment TEXT);
            CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT, private_comment TEXT);
            CREATE TABLE occurrence_book (occurrence_id TEXT, book_id TEXT, page_start INTEGER, private_comment TEXT,
                PRIMARY KEY (occurrence_id, book_id));
            CREATE TABLE genre (id INTEGER PRIMARY KEY, name TEXT);
            INSERT INTO occurrence VALUES (1, 'ἡ βίβλος', 'public', NULL);
            INSERT INTO book VALUES (5, 'A book', NULL);
            INSERT INTO occurrence_book VALUES ('1', '5', 12, '{SECRET}');
            INSERT INTO genre VALUES (1, 'Scribe-related epigram');
        """)
        conn.close()


class PublicCopyTest(Case):
    def test_no_private_column_left(self):
        public = make_public_copy(self.working)
        self.assertEqual(find_private_columns(public), [])

    def test_no_private_text_left_in_the_bytes(self):
        self.assertIn(SECRET.encode(), self.working.read_bytes())
        self.assertNotIn(SECRET.encode(), make_public_copy(self.working).read_bytes())

    def test_everything_else_is_kept(self):
        changes = zenodo_upload.find_changes(self.working, make_public_copy(self.working))
        self.assertEqual(changes, [f"~ {t}: columns added: [], removed: ['private_comment']"
                                   for t in ("book", "occurrence", "occurrence_book")])

    def test_working_file_can_be_used_for_the_next_run(self):
        # The migration writes to private_comment, so the column has to stay there.
        make_public_copy(self.working)
        self.assertEqual({t for t, _ in find_private_columns(self.working)}, {"occurrence", "book", "occurrence_book"})

    def test_same_file_name_in_a_folder_of_its_own(self):
        public = make_public_copy(self.working)
        self.assertEqual(public.name, "dbbe_archive.sqlite")
        self.assertEqual([p.name for p in public.parent.iterdir()], ["dbbe_archive.sqlite"])

    def test_replaces_an_earlier_public_copy(self):
        make_public_copy(self.working)
        conn = sqlite3.connect(self.working)
        conn.execute("INSERT INTO genre VALUES (2, 'Text-related epigram')")
        conn.commit()
        conn.close()
        conn = sqlite3.connect(make_public_copy(self.working))
        self.assertEqual(conn.execute("SELECT count(*) FROM genre").fetchone()[0], 2)
        conn.close()

    def test_includes_changes_still_in_the_write_ahead_log(self):
        # get_db_connection uses WAL: recent rows may not be in the main file yet.
        conn = sqlite3.connect(self.working)
        self.addCleanup(conn.close)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("INSERT INTO genre VALUES (2, 'Text-related epigram')")
        conn.commit()
        copy = sqlite3.connect(make_public_copy(self.working))
        self.assertEqual(copy.execute("SELECT count(*) FROM genre").fetchone()[0], 2)
        copy.close()


class UploadGuardTest(Case):
    def upload(self, folder):
        no_network = mock.Mock(side_effect=AssertionError("went to the network"))
        with quiet(), mock.patch.multiple(zenodo_upload.requests, get=no_network, post=no_network, put=no_network, delete=no_network):
            zenodo_upload.upload_sqlite_files_to_zenodo(str(folder), True, "123")

    def test_refuses_a_file_with_private_comments(self):
        with self.assertRaisesRegex(RuntimeError, "occurrence_book"):
            self.upload(self.folder)

    def test_lets_the_public_copy_through(self):
        # Reaching the network means it got past the guard.
        with self.assertRaisesRegex(AssertionError, "went to the network"):
            self.upload(make_public_copy(self.working).parent)


class LinkingTest(unittest.TestCase):
    """The step that used to copy private comments into public exports."""

    def link(self, public_release):
        conn = sqlite3.connect(":memory:", isolation_level=None)
        self.addCleanup(conn.close)
        conn.executescript("""
            CREATE TABLE occurrence (id INTEGER PRIMARY KEY);
            CREATE TABLE occurrence_book (occurrence_id TEXT, book_id TEXT, page_start INTEGER, page_end INTEGER, url TEXT,
                image TEXT, private_comment TEXT, PRIMARY KEY (occurrence_id, book_id));
            INSERT INTO occurrence VALUES (1);
        """)
        pg_cursor = mock.Mock()
        pg_cursor.fetchall.side_effect = [[(5, 1, "occurrence", "12", "13", None, None, SECRET)], [(5, "book")]]
        kept_open = mock.Mock(wraps=conn, close=lambda: None)
        with mock.patch.dict(os.environ, {"PUBLIC_RELEASE": public_release}), \
                mock.patch.object(linking, "get_db_connection", return_value=(kept_open, conn.cursor())), \
                mock.patch.object(linking, "get_postgres_connection", return_value=(mock.Mock(), pg_cursor)):
            linking.link_bibliographies_to_bibsubjects()
        return conn.execute("SELECT page_start, page_end, private_comment FROM occurrence_book").fetchall()

    def test_public_release_leaves_the_comment_out_but_keeps_the_link(self):
        self.assertEqual(self.link("true"), [(12, 13, None)])

    def test_internal_export_keeps_the_comment(self):
        self.assertEqual(self.link("false"), [(12, 13, SECRET)])


@unittest.skipUnless(os.getenv("REAL_SQLITE"), "set REAL_SQLITE to try a real export")
class RealExportTest(unittest.TestCase):
    def test_real_export(self):
        source = Path(os.environ["REAL_SQLITE"])
        comments = set()
        conn = sqlite3.connect(f"{source.resolve().as_uri()}?mode=ro", uri=True)
        for table, column in find_private_columns(source):
            comments |= {c for (c,) in conn.execute(f'SELECT "{column}" FROM "{table}" WHERE length("{column}") > 25')}
        conn.close()
        with tempfile.TemporaryDirectory() as folder:
            public = make_public_copy(source, Path(folder))
            self.assertEqual(find_private_columns(public), [])
            content = public.read_bytes()
            self.assertEqual([c for c in comments if c.encode() in content], [])
            changes = zenodo_upload.find_changes(source, public)
        self.assertTrue(all("columns added: [], removed: ['private_comment']" in c for c in changes), changes)
        print(f"\n{len(comments)} different comments checked, {len(changes)} tables lost only private_comment")


if __name__ == "__main__":
    unittest.main()
