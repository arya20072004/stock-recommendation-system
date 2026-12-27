import os
import sys
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()
client = MongoClient(os.environ["MONGO_URI"])
db = client["stock_market_db"]

r = db.model_registry.find_one({"status": "ACTIVE", "ticker": "WIPRO.NS"})
print("WIPRO.NS ACTIVE model_registry:")
for k, v in r.items():
    print(f"  {k}: {v}")
