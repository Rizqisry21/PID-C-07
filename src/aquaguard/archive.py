import os
from contextlib import contextmanager

from pymongo import MongoClient
from pymongo.write_concern import WriteConcern


@contextmanager
def archive():
    with MongoClient(os.environ.get("MONGO_URI", "mongodb://mongo:27017"), serverSelectionTimeoutMS=5000) as client:
        collection = client["aquaguard"].get_collection("raw_telemetry", write_concern=WriteConcern(w=1, j=True))
        collection.create_index([("source", 1), ("event_time", 1)])
        yield client, collection
