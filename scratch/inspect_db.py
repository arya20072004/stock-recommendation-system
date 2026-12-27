import os
import sys
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()
client = MongoClient(os.environ["MONGO_URI"])
db = client["stock_market_db"]

print("Collections:")
for col in db.list_collection_names():
    print(f" - {col}")
    doc = db[col].find_one()
    print(f"   Example doc keys: {list(doc.keys()) if doc else 'empty'}")
