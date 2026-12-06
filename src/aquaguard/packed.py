import json
import logging
import zlib
from dataclasses import asdict
from io import BytesIO

from bson import Binary
from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from aquaguard.archive import archive
from aquaguard.simulator import Delivery, record_injection

HOUR = 3600


def write_backfill(sim, start, run_id, seconds, manifest, *, restore_manifest):
    config = {
        "start": start, "seconds": seconds, "seed": sim.seed, "rates": sim.rates,
        "stuck_rate": sim.stuck_rate, "storage": "packed-v1",
        "faults": [asdict(fault) for faults in sim.faults.values() for fault in faults],
    }
    with archive() as (_, raw):
        runs = raw.database.get_collection("backfill_runs", write_concern=WriteConcern(w=1, j=True))
        chunks = raw.database.get_collection("backfill_chunks", write_concern=WriteConcern(w=1, j=True))
        chunks.create_index([("run_id", 1), ("hour", 1)], unique=True)
        prior = runs.find_one_and_update({"_id": run_id}, {"$setOnInsert": {"config": config}},
                                         upsert=True, return_document=ReturnDocument.AFTER)
        if prior["config"] != config:
            raise ValueError("backfill run ID already belongs to a different configuration")
        if prior.get("complete"):
            logging.info("Packed archive %s already complete: %d deliveries", run_id, prior["deliveries"])
            if restore_manifest:
                for chunk in read_chunks(raw, run_id, start, start + seconds + HOUR):
                    for arrived, record, tag in chunk:
                        if tag:
                            record_injection(manifest, Delivery(arrived, record, tag))
            return restore_manifest

        hour, count, total, compressed_size = start // HOUR * HOUR, 0, 0, 0
        buffer = BytesIO()

        def flush():
            nonlocal total, compressed_size
            if count:
                compressed = zlib.compress(buffer.getvalue(), level=1)
                chunks.replace_one({"run_id": run_id, "hour": hour},
                                   {"run_id": run_id, "hour": hour, "count": count, "ndjson_zlib": Binary(compressed)},
                                   upsert=True)
                total += count
                compressed_size += len(compressed)

        for _, deliveries in sim.ticks(start, run_id, seconds):
            for delivery in deliveries:
                bucket = delivery.second // HOUR * HOUR
                if bucket != hour:
                    flush()
                    hour, count, buffer = bucket, 0, BytesIO()
                    if bucket % 86400 == 0:
                        logging.info("Packed %d deliveries so far", total)
                row = [delivery.second, delivery.record, delivery.injection]
                buffer.write(json.dumps(row, separators=(",", ":")).encode() + b"\n")
                record_injection(manifest, delivery)
                count += 1
        flush()
        runs.update_one({"_id": run_id}, {"$set": {"complete": True, "deliveries": total, "compressed_bytes": compressed_size}})
        logging.info("Packed %s: %d deliveries in %.1f MiB", run_id, total, compressed_size / 2**20)
    return True


def read_chunks(raw, run_id, start, end):
    criteria = {"run_id": run_id, "hour": {"$gte": start // HOUR * HOUR, "$lt": end}}
    for chunk in raw.database["backfill_chunks"].find(criteria).sort("hour", 1):
        yield (json.loads(line) for line in BytesIO(zlib.decompress(chunk["ndjson_zlib"])))
