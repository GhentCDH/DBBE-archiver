import sys
from .init_db import create_base_tables
from app.migrations.migrate_verses.migrate_verses import migrate_verses
from app.migrations.migrate_persons import migrate_persons
from app.migrations.migrate_types import migrate_types
from app.migrations.migrate_occurrences import migrate_occurrences
from app.migrations.migrate_manuscripts import migrate_manuscripts
from app.migrations.migrate_bibliographies import migrate_bibliographies
from .zenodo_upload import upload_sqlite_files_to_zenodo
from .common import MAIN_DB_PATH, NORMALIZATION_STATS, get_public_release
from .public_release import make_public_copy
import os

def str_to_bool(value: str) -> bool:
    return value.lower() in {"1", "true", "yes", "on"}


def run_migration():
    steps = [
        ("Initializing database", create_base_tables),
        ("Migrating verses", migrate_verses),
        ("Migrating persons", migrate_persons),
        ("Migrating manuscripts", migrate_manuscripts),
        ("Migrating occurrence", migrate_occurrences),
        ("Migrating type", migrate_types),
        ("Migrating bibliographies", migrate_bibliographies),

    ]

    for i, (step_name, step_func) in enumerate(steps, 1):
        try:
            step_func()
            print(f"{step_name}")
        except Exception as e:
            print(f"Error in {step_name}: {str(e)}")
            print(f"Migration failed at step {i}")
            sys.exit(1)


if __name__ == "__main__":
    run_migration()
    print(
        f"Normalization stats: {NORMALIZATION_STATS['changed']} changed, {NORMALIZATION_STATS['unchanged']} unchanged")
    if NORMALIZATION_STATS["samples"]:
        print("Some sample changes:")
        for original, normalized in NORMALIZATION_STATS["samples"]:
            print(f"'{original}' → '{normalized}'")

    data_folder = os.path.dirname(MAIN_DB_PATH)
    if get_public_release():
        public_copy = make_public_copy(MAIN_DB_PATH)
        data_folder = str(public_copy.parent)
        print(f"Public file, without private comments: {public_copy}")

    enable_zenodo_upload = str_to_bool(
        os.getenv("ENABLE_ZENODO_UPLOAD", "false")
    )

    if enable_zenodo_upload:
        publish_draft=str_to_bool(os.getenv("PUBLISH_DRAFT", "false"))
        deposition_id=os.getenv("DEPOSITION_ID", None)
        upload_sqlite_files_to_zenodo(data_folder,publish_draft,deposition_id)
    else:
        print("Zenodo upload not enabled")