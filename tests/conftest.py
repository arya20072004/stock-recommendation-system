"""
Suite-wide safety net for production model artifacts.

src.ml.model_registry.reconcile_all_manifests() deletes saved_models/<ticker>_active.json
for every ticker that has no ACTIVE record in the database it is given. Its
MODELS_DIR is the relative path "saved_models", so any test that reaches
reconciliation with an empty mock database (e.g. tests/test_prediction_lifecycle.py
via generate_and_persist_predictions) used to wipe all real production manifests.

1. Every test runs with the registry's MODELS_DIR / FEATURES_DIR pointed at a
   throwaway directory. Tests that patch these paths themselves still win,
   because their patches are applied after this autouse fixture.
2. The real manifests are snapshotted for the whole session; if any are changed
   or deleted they are restored and the run fails loudly.
3. No test can reach the real MongoDB, whatever order or subset is run. This happens at import, before
   any test module can import app.py or src.*: pymongo.MongoClient becomes mongomock's, and MONGO_URI
   points nowhere (load_dotenv does not override a variable that is already set), which also covers
   subprocesses. Tests that patch MongoClient themselves still win.
4. No test touches the real accounts or positions databases, and every test is signed in as TEST_USER, since the
   site needs a login. tests/test_accounts.py overrides `_signed_in` to test the real thing.
"""

import glob
import os
import sys
import tempfile

import mongomock
import pymongo
import pytest

os.environ["MONGO_URI"] = "mongodb://tests.invalid:27017/?serverSelectionTimeoutMS=500"
pymongo.MongoClient = mongomock.MongoClient
_user_data = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
os.environ["ACCOUNTS_DB"] = os.path.join(_user_data.name, "accounts.db")
os.environ["SHORTLIST_DB"] = os.path.join(_user_data.name, "shortlist.db")
os.environ["POSITIONS_DB"] = os.path.join(_user_data.name, "positions.db")
TEST_USER = {"id": 1, "username": "tester", "name": "Tester"}
os.environ["GROQ_API_KEY"] = ""  # no test may call the real language model either
os.environ["TELEGRAM_BOT_TOKEN"] = ""  # or message anyone

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

REAL_MANIFEST_GLOB = os.path.join(PROJECT_ROOT, "saved_models", "*_active.json")


def _read_manifests():
    snapshot = {}
    for path in glob.glob(REAL_MANIFEST_GLOB):
        with open(path, "rb") as fh:
            snapshot[path] = fh.read()
    return snapshot


@pytest.fixture(autouse=True)
def _isolate_model_registry_dirs(tmp_path, monkeypatch):
    import src.ml.model_registry as model_registry

    models_dir = tmp_path / "isolated_saved_models"
    features_dir = tmp_path / "isolated_saved_features"
    models_dir.mkdir()
    features_dir.mkdir()
    monkeypatch.setattr(model_registry, "MODELS_DIR", str(models_dir))
    monkeypatch.setattr(model_registry, "FEATURES_DIR", str(features_dir))


@pytest.fixture(autouse=True)
def _signed_in(monkeypatch):
    monkeypatch.setattr("src.accounts.api.session_user", lambda: dict(TEST_USER))


@pytest.fixture(autouse=True, scope="session")
def _protect_real_manifests():
    before = _read_manifests()
    yield
    after = _read_manifests()
    damaged = sorted(
        path for path, content in before.items() if after.get(path) != content
    )
    if damaged:
        for path in damaged:
            with open(path, "wb") as fh:
                fh.write(before[path])
        pytest.fail(
            f"Test suite modified/deleted {len(damaged)} real production manifest(s) "
            f"in saved_models/ (restored from pre-run snapshot): "
            f"{[os.path.basename(p) for p in damaged][:10]}",
            pytrace=False,
        )
