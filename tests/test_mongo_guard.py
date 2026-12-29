"""The suite must never reach the real MongoDB (see conftest.py)."""

import os
import subprocess
import sys
from pathlib import Path

import mongomock
import pymongo

def test_app_and_new_clients_use_the_mock():
    import app

    assert isinstance(app.client, mongomock.MongoClient)
    assert issubclass(pymongo.MongoClient, mongomock.MongoClient)

def test_dotenv_cannot_bring_the_real_address_back():
    code = ("import os; from dotenv import load_dotenv; load_dotenv('.env'); "
            "print('tests.invalid' in os.environ['MONGO_URI'])")
    assert "tests.invalid" in os.environ["MONGO_URI"]
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=Path(__file__).parents[1], check=True)
    assert out.stdout.strip() == "True"
