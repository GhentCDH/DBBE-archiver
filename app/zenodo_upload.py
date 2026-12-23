import unicodedata
import os
import requests
from dotenv import load_dotenv
from datetime import date
import re
import subprocess
import markdown
import unicodedata


SOURCE_RECORD_ID=os.getenv("DEPOSITION_ID", "")
load_dotenv()
ZENODO_TOKEN = os.getenv("ZENODO_TOKEN", "")
ZENODO_API_URL = os.getenv("ZENODO_API_URL", "https://sandbox.zenodo.org/api/deposit/depositions")
DEPOSITION_TITLE = os.getenv("DEPOSITION_TITLE", "Dataset of Byzantine Book Epigrams")
ZENODO_BASE = os.getenv("ZENODO_BASE", "https://sandbox.zenodo.org/")

NEW_CREATORS = [
    {"name": "Kyriaki Giannikou", "orcid": "0000-0002-5865-0810", "affiliation":"Ghent University"},
    {"name": "Eleonora Lauro", "orcid": "0009-0008-1228-617X", "affiliation":"Ghent University"},
    {"name": "Juan Bautista Juan López", "orcid": "0000-0002-7092-5338", "affiliation":"Ghent University"},
    {"name": "Francesca Samorì", "orcid": "0000-0003-1093-6980", "affiliation":"Ghent University"},
    {"name": "Paulien Lemay", "orcid": "0009-0004-2388-9233", "affiliation":"Ghent University"},
    {"name": "Joren Six", "orcid": "0000-0001-7671-1907", "affiliation":"Ghent University"},
    {"name": "Frederic Lamsens", "orcid": "0000-0002-1527-5723", "affiliation":"Ghent University"},
    {"name": "Maxime Deforche", "orcid": "0000-0002-2132-0439", "affiliation":"Ghent University"},
    {"name": "Ricarda Schier", "orcid": "0000-0002-3751-7535", "affiliation":"Ghent University"},
    {"name": "Grigory Vorobyev", "orcid": "0009-0006-3691-4746", "affiliation":"Ghent University"},
    {"name": "PIRIL US MACLENNAN", "orcid": "0000-0003-1344-1633", "affiliation":"Ghent University"},
    {"name": "Floris Bernard", "orcid":"0000-0003-3041-2762", "affiliation":"Ghent University"},
    {"name": "Marthe Nemegeer", "orcid": "0009-0001-9901-0916"},
    {"name": "Raf Praet", "orcid": "0000-0003-4793-5308"},
    {"name": "Lev Shadrin", "orcid": "0009-0000-9743-9981"},
    {"name":"Sofia Belioti","orcid":"0000-0002-4760-2637"},
    {"name": "Anna Gregoriani", "orcid":"0009-0006-0589-1588"},
    {"name":"Evelyne Diels", "orcid":"0009-0001-8176-9019"},
    {"name":"Quinten Goethals", "orcid":"0009-0005-5835-3110"}

]
CONTRIBUTORS = [
    {
        "name": "Lemay, Paulien",
        "affiliation": "Ghent CDH",
        "orcid": "0009-0004-2388-9233",
        "type": "ContactPerson"
    },
    {
        "name": "Demoen, Kristoffel",
        "orcid": "0000-0003-3831-6329",
        "type": "ContactPerson"
    }
]
TWO_WORD_FIRST_NAMES = {"Juan Bautista"}

AFFILIATION_ALIASES = [
    (["universiteit gent", "university ghent", "ugent", "ghent university", "ghent univ"], "Ghent University"),
    (["ku leuven", "katholieke universiteit leuven", "university of leuven"], "KU Leuven"),
    (["vrije universiteit brussel", "vub"], "Vrije Universiteit Brussel"),
    (["université libre de bruxelles", "ulb"], "Université libre de Bruxelles"),
]

######################
import sqlite3
import tempfile
from pathlib import Path
from .public_release import refuse_private_data

def get_latest_sqlite_url(deposition_id: str, headers: dict, filename: str) -> str | None:
    r = requests.get(f"{ZENODO_BASE}api/records/{deposition_id}/versions/latest", headers=headers)
    r.raise_for_status()
    files = r.json().get("files", [])
    for f in files:
        if f.get("key") == filename:
            return f["links"]["self"]
    return None


def comparable_columns(conn, db: str, table: str, tables: set) -> dict:
    """
    Column name -> SQL expression to compare, for one table.
    Values that the export makes up itself are left out, because they differ
    between two exports of the same data:
    - identification.id is numbered in order of insertion;
    - cities of PhDs and varia get the next free location.id, so those are
      compared by name (see resolve_location in insert_phds.py);
    - the roles Subject and Content get the current time (see common.py).
    """
    columns = {name: f'"{name}"' for (name,) in
               conn.execute("SELECT name FROM pragma_table_info(?, ?)", (table, db))}
    if table == "identification":
        columns.pop("id", None)
    elif table in ("phd", "bib_varia") and "city" in columns and "location" in tables:
        columns["city"] = f'coalesce((SELECT l.name FROM {db}.location l WHERE l.id = city), city)'
    elif table == "location":
        cities = [f"SELECT city FROM {db}.{t} WHERE city IS NOT NULL" for t in ("phd", "bib_varia") if t in tables]
        if cities:
            columns["id"] = f"CASE WHEN id NOT IN ({' UNION '.join(cities)}) THEN id END"
    elif table == "roles":
        for name in ("created", "modified"):
            if name in columns:
                columns[name] = f"CASE WHEN name NOT IN ('Subject', 'Content') THEN {name} END"
    return columns


def find_changes(old_path: str, new_path: str) -> list:
    """Describe every difference in content between two exports, one line per table."""
    conn = sqlite3.connect(":memory:", uri=True)
    try:
        for db, path in (("old", old_path), ("new", new_path)):
            conn.execute(f"ATTACH ? AS {db}", (f"{Path(path).resolve().as_uri()}?mode=ro",))
        old_tables, new_tables = (
            {name for (name,) in conn.execute(
                f"SELECT name FROM {db}.sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")}
            for db in ("old", "new"))

        changes = []
        for table in sorted(old_tables | new_tables):
            if table not in old_tables:
                changes.append(f"+ new table: {table}")
                continue
            if table not in new_tables:
                changes.append(f"- removed table: {table}")
                continue

            old = comparable_columns(conn, "old", table, old_tables)
            new = comparable_columns(conn, "new", table, new_tables)
            if old.keys() != new.keys():
                added, removed = sorted(new.keys() - old.keys()), sorted(old.keys() - new.keys())
                changes.append(f"~ {table}: columns added: {added}, removed: {removed}")
            shared = sorted(old.keys() & new.keys())
            if not shared:
                continue

            # Identical rows are counted, so a duplicate is noticed as well.
            def rows(db, columns):
                positions = ", ".join(str(i + 1) for i in range(len(shared)))
                return (f'SELECT {", ".join(columns[c] for c in shared)}, count(*) '
                        f'FROM {db}."{table}" GROUP BY {positions}')

            def only_in(first, second):
                return conn.execute(f"SELECT count(*) FROM ({first} EXCEPT {second})").fetchone()[0]

            old_rows, new_rows = rows("old", old), rows("new", new)
            appeared, disappeared = only_in(new_rows, old_rows), only_in(old_rows, new_rows)
            if appeared or disappeared:
                changes.append(f"~ {table}: {appeared} rows new or changed, {disappeared} rows removed or changed")
        return changes
    finally:
        conn.close()


def has_changes(new_sqlite_path: str, deposition_id: str, headers: dict) -> bool:
    print("Checking for changes against latest published version...")
    url = get_latest_sqlite_url(deposition_id, headers, os.path.basename(new_sqlite_path))
    if not url:
        print("  No previous SQLite found — treating as first upload.")
        return True

    print(f"  Downloading previous SQLite for comparison...")
    r = requests.get(url, headers=headers, stream=True)
    r.raise_for_status()
    tmp = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
    for chunk in r.iter_content(chunk_size=8192):
        tmp.write(chunk)
    tmp.close()

    try:
        changes = find_changes(tmp.name, new_sqlite_path)
    finally:
        os.unlink(tmp.name)

    if not changes:
        print("  No changes detected — skipping deployment.")
        return False

    for change in changes:
        print(f"  {change}")
    return True

#######################

def normalize_affiliation(affiliation: str) -> str:
    """Map known affiliation variants to a canonical name."""
    lower = affiliation.strip().lower()
    for variants, canonical in AFFILIATION_ALIASES:
        if any(variant in lower for variant in variants):
            return canonical
    return affiliation  # return as-is if no match found

def get_affiliation_from_orcid(orcid: str) -> str | None:
    url = f"https://pub.orcid.org/v3.0/{orcid}/employments"
    headers = {"Accept": "application/json"}
    try:
        r = requests.get(url, headers=headers, timeout=5)
        r.raise_for_status()
        data = r.json()

        groups = data.get("affiliation-group", [])
        if not groups:
            return None

        for group in groups:
            for summary in group.get("summaries", []):
                emp = summary.get("employment-summary", {})
                if emp.get("end-date") is None:  # currently active
                    name = emp.get("organization", {}).get("name")
                    if name:
                        return normalize_affiliation(name)
        return None
    except Exception as e:
        print(f"Could not fetch affiliation for ORCID {orcid}: {e}")
        return None

def enrich_with_orcid(creator: dict) -> dict:
    orcid = creator.get("orcid")
    if not orcid:
        return creator

    orcid_affiliation = get_affiliation_from_orcid(orcid)
    if not orcid_affiliation:
        return creator

    existing_affiliation = creator.get("affiliation")
    # Also normalize the existing affiliation for comparison, so that
    # e.g. "Ghent CDH" vs "Ghent University" is caught correctly
    normalized_existing = normalize_affiliation(existing_affiliation) if existing_affiliation else None

    if not existing_affiliation:
        print(f"  {creator['name']}: adding affiliation from ORCID → {orcid_affiliation}")
        return {**creator, "affiliation": orcid_affiliation}
    elif normalized_existing != orcid_affiliation:
        print(f"  {creator['name']}: updating affiliation {existing_affiliation!r} → {orcid_affiliation!r}")
        return {**creator, "affiliation": orcid_affiliation}
    else:
        # Affiliation matches after normalization — but update the stored string
        # to the canonical form if it wasn't already
        if existing_affiliation != normalized_existing:
            return {**creator, "affiliation": normalized_existing}
        return creator
def normalize(s):
    return unicodedata.normalize("NFD", s).encode("ascii", "ignore").decode("ascii").lower()

def sort_key(creator):
    name = creator.get("name", "").strip()
    parts = name.split()

    for first in TWO_WORD_FIRST_NAMES:
        if name.startswith(first):
            return normalize(parts[2])

    return normalize(parts[1]) if len(parts) > 1 else normalize(name)

def get_creators_from_record(record_id: str, headers: dict) -> list:
    r = requests.get(f"{ZENODO_BASE}api/records/{record_id}", headers=headers)
    r.raise_for_status()
    creators = r.json().get("metadata", {}).get("creators", [])
    print(f"Found {len(creators)} creators from record {record_id}")
    return creators


def get_merged_creators(record_id: str, headers: dict, new_creators: list) -> list:
    r = requests.get(f"{ZENODO_BASE}api/records/{record_id}", headers=headers)
    r.raise_for_status()
    existing_creators = r.json().get("metadata", {}).get("creators", [])
    print(f"Found {len(existing_creators)} creators from record {record_id}")

    new_orcids = {c.get("orcid") for c in new_creators if c.get("orcid")}
    new_names = {normalize(c.get("name", "")) for c in new_creators}

    filtered_existing = [
        c for c in existing_creators
        if c.get("orcid") not in new_orcids
        and normalize(c.get("name", "")) not in new_names
    ]
    overridden = len(existing_creators) - len(filtered_existing)
    print(f"Overriding {overridden} existing creators with updated entries from NEW_CREATORS")

    # Merge: NEW_CREATORS takes priority over existing for overlapping people,
    # then enrich everyone with live ORCID data (only adds/updates, never removes)
    merged = [enrich_with_orcid(c) for c in filtered_existing + new_creators]

    pinned = [c for c in merged if c.get("name") == "Kristoffel Demoen"]
    rest = sorted(
        [c for c in merged if c.get("name") != "Kristoffel Demoen"],
        key=sort_key
    )

    return pinned + rest

def markdown_to_html(md_text):
    return markdown.markdown(
        md_text,
        extensions=[
            "extra",        # tables, fenced code, etc.
            "sane_lists",
            "toc"
        ]
    )

def extract_db_schema_from_readme(readme_path):
    with open(readme_path, "r", encoding="utf-8") as f:
        content = f.read()

    match = re.search(
        r"<!-- BEGIN DB_SCHEMA -->(.*?)<!-- END DB_SCHEMA -->",
        content,
        re.DOTALL
    )

    if not match:
        raise RuntimeError("DB_SCHEMA section not found in README.md")

    return match.group(1).strip()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))  # /app/app
PROJECT_ROOT = os.path.abspath(os.path.join(BASE_DIR, ".."))  # /app
README_PATH = os.path.join(PROJECT_ROOT, "README.md")
html_template_path = os.path.join(BASE_DIR, "DB_DESCRIPTION.html")

with open(html_template_path, "r", encoding="utf-8") as f:
    html_template = f.read()

schema_md = extract_db_schema_from_readme(README_PATH)
schema_html = markdown_to_html(schema_md)


description_text = html_template.replace(
    "<!-- DB_SCHEMA_PLACEHOLDER -->",
    schema_html
)

def upload_sqlite_files_to_zenodo(folder_path, publish, deposition_id):
    headers = {"Authorization": f"Bearer {ZENODO_TOKEN}"}
    today_str = date.today().isoformat()

    # ── Find new sqlite ───────────────────────────────────────────────────────
    sqlite_files = [f for f in os.listdir(folder_path) if f.endswith(".sqlite")]
    if not sqlite_files:
        print("No SQLite files found — aborting.")
        return
    new_sqlite_path = os.path.join(folder_path, sqlite_files[0])
    for name in sqlite_files:
        refuse_private_data(os.path.join(folder_path, name))

    # ── Bail out if nothing changed ───────────────────────────────────────────
    if deposition_id is not None and not has_changes(new_sqlite_path, deposition_id, headers):
        print("Nothing to deploy.")
        return
    #########################

    creators = get_merged_creators(SOURCE_RECORD_ID, headers, NEW_CREATORS)

    deposition_data = {
        "metadata": {
            "title": DEPOSITION_TITLE,
            "upload_type": "dataset",
            "description": description_text,
            "creators": creators or [{"name": "Paulien Lemay", "affiliation": "Ghent CDH"}],
            "access_right": "open",
            "contributors": CONTRIBUTORS,
            "publication_date": today_str,
            "keywords": ["Byzantine studies","Manuscript studies","Byzantium", "Digital humanities"],
            "related_identifiers": [{'relation': 'isSupplementTo',
                                     'identifier':'10.5281/zenodo.7682522',
                                     "resource_type":"dataset",
                                     "scheme":"doi"}],
            "subjects":[{"term": "Digital humanities",
                         "identifier": "https://publications.europa.eu/resource/authority/8mn/euroscivoc/0627c833-88fb-4bbd-86b4-1eb20529fb17",
                         "scheme": "url"}],
            "custom": {
                "code:codeRepository": "https://github.com/GhentCDH/DBBE-archiver",
                "code:programmingLanguage": [
                    {
                        "id": "python",
                        "title": {
                            "en": "Python"
                        }
                    }
                ],
                "code:developmentStatus": {
                    "id": "active",
                    "title": {
                        "en": "Active"
                    }
                }
            },
            "language":"eng"
        }
    }

    if deposition_id is None:
        print("Creating new deposition...")
        r = requests.post(ZENODO_API_URL, params={}, json=deposition_data, headers=headers)
        r.raise_for_status()
        deposition = r.json()
        new_deposition_id = deposition["id"]
        deposition_id = new_deposition_id
        print(f"Created new deposition ID: {new_deposition_id}")

    else:
        print("Creating new version...")
        r = requests.post(f"{ZENODO_API_URL}/{deposition_id}/actions/newversion", headers=headers)
        r.raise_for_status()
        response = r.json()

        latest_draft_url = response['links']['latest_draft']
        new_deposition_id = latest_draft_url.rstrip("/").split("/")[-1]
        deposition_id = new_deposition_id
        print(f"Created new version with draft ID: {new_deposition_id}")

        r_update = requests.put(f"{ZENODO_API_URL}/{deposition_id}", headers=headers, json=deposition_data)
        r_update.raise_for_status()
        print(f"Updated publication date to {today_str}")

        r_files = requests.get(f"{ZENODO_API_URL}/{deposition_id}", headers=headers)
        r_files.raise_for_status()
        deposition_details = r_files.json()

        filename_to_find = "dbbe_archive.sqlite"
        file_id = None
        for f in deposition_details.get("files", []):
            if f["filename"] == filename_to_find:
                file_id = f["id"]
                break

        if file_id:
            try:
                r = requests.delete(f"{ZENODO_API_URL}/{deposition_id}/files/{file_id}", headers=headers)
                r.raise_for_status()
                print(f"✓ Deleted old {filename_to_find}")
            except Exception as e:
                print(f'Failed removing old SQL file: {e}')

    # Upload SQLite files
    sqlite_files = [f for f in os.listdir(folder_path) if f.endswith(".sqlite")]
    print(f"Found {len(sqlite_files)} SQLite files to upload")

    for file_name in sqlite_files:
        file_path = os.path.join(folder_path, file_name)
        print(f"Uploading {file_name}...")
        upload_url = f"{ZENODO_API_URL}/{deposition_id}/files"
        with open(file_path, 'rb') as f:
            files = {'file': f}
            data = {'name': file_name}
            resp = requests.post(upload_url, headers=headers, files=files, data=data)
            if not resp.ok:
                print(f"Upload failed: {resp.status_code}")
                print(resp.json())
            resp.raise_for_status()
        print(f"✓ Uploaded {file_name}")

    if publish:
        print(f"Publishing deposition {deposition_id}...")
        publish_url = f"{ZENODO_API_URL}/{deposition_id}/actions/publish"
        pub_resp = requests.post(publish_url, headers=headers)
        if pub_resp.status_code == 202:
            print(f"✓ Deposition {deposition_id} published successfully.")
        else:
            print(f"Deposition {deposition_id} created but not published. Status: {pub_resp.status_code}")
            print(pub_resp.text)
    else:
        print(f"Deposition {deposition_id} saved as draft (not published)")

    print(f"\nAll files processed for deposition {deposition_id}.")