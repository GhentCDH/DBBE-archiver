"""Make the file that may be published: the export without private columns."""
import sqlite3
from pathlib import Path

PRIVATE_COLUMNS = ("private_comment",)


def _connect(path):
    return sqlite3.connect(f"{Path(path).resolve().as_uri()}?mode=ro", uri=True)


def find_private_columns(db_path) -> list:
    """(table, column) for every private column, filled in or not."""
    conn = _connect(db_path)
    try:
        return conn.execute(
            "SELECT m.name, c.name FROM sqlite_master m JOIN pragma_table_info(m.name) c "
            f"WHERE m.type = 'table' AND c.name IN ({', '.join('?' * len(PRIVATE_COLUMNS))}) ORDER BY 1, 2",
            PRIVATE_COLUMNS).fetchall()
    finally:
        conn.close()


def make_public_copy(db_path, folder=None) -> Path:
    """
    Copy the export to <its folder>/public/ without private columns.
    The export itself keeps them, because a next run writes to them again.
    """
    db_path = Path(db_path)
    folder = Path(folder) if folder else db_path.parent / "public"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / db_path.name
    target.unlink(missing_ok=True)

    # VACUUM INTO also takes along rows that are still in the write-ahead log.
    conn = _connect(db_path)
    try:
        conn.execute("VACUUM INTO ?", (str(target),))
    finally:
        conn.close()

    conn = sqlite3.connect(target, isolation_level=None)
    try:
        for table, column in find_private_columns(target):
            conn.execute(f'ALTER TABLE "{table}" DROP COLUMN "{column}"')
        # Dropped values stay in the file as free space until it is rebuilt.
        conn.execute("VACUUM")
    finally:
        conn.close()
    return target


def refuse_private_data(db_path) -> None:
    """Last check before an upload."""
    found = find_private_columns(db_path)
    if found:
        raise RuntimeError(f"Not uploading {db_path}: it has private columns in "
                           f"{', '.join(table for table, _ in found)}. Upload the result of make_public_copy instead.")
