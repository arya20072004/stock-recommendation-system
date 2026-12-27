import os
import sys
from dotenv import load_dotenv
from pymongo import MongoClient
import pprint

load_dotenv()
client = MongoClient(os.environ["MONGO_URI"])
db = client["stock_market_db"]

runs = list(db.pipeline_runs.find().sort("started_at", -1).limit(5))
for r in runs:
    print(r["started_at"], r["status"], r.get("market_date"), r["run_id"])

# And check prediction_history market_date
preds = list(db.prediction_history.find().sort("prediction_timestamp", -1).limit(1))
print("\nPrediction target date (market_date):", preds[0].get("market_date"))
