"""Process bounded synthetic inspection summaries."""
import argparse
import math
import time
from threading import Event
from .store import Queue


def validate(payload):
    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object")
    asset = payload.get("asset")
    readings = payload.get("readings")
    if not isinstance(asset, str) or not 1 <= len(asset.strip()) <= 100:
        raise ValueError("Asset name must contain 1 to 100 characters")
    if not isinstance(readings, list) or not 1 <= len(readings) <= 10000:
        raise ValueError("Provide 1 to 10000 readings")
    if not all(type(x) in (int, float) and abs(x) <= 1000000 and math.isfinite(x) for x in readings):
        raise ValueError("Readings must be finite numbers in the demo range")
    return {"asset": asset.strip(), "readings": readings,
            "fail_first": payload.get("fail_first") is True}


def process(payload, attempt):
    if payload["fail_first"] and attempt == 1:
        raise RuntimeError("Simulated temporary processing error")
    values = payload["readings"]
    return {"asset": payload["asset"], "count": len(values),
            "minimum": min(values), "maximum": max(values),
            "mean": round(sum(values) / len(values), 3),
            "review_required": True}


def once(queue):
    job = queue.claim()
    if job is None:
        return False
    try:
        result = process(job["payload"], job["attempt"])
    except Exception as exc:
        queue.finish(job["id"], job["token"], error=str(exc))
    else:
        queue.finish(job["id"], job["token"], result=result)
    return True


def serve(queue, stop):
    while not stop.is_set():
        if not once(queue):
            stop.wait(.25)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="data/queue.sqlite3")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    queue = Queue(args.db)
    if args.once:
        once(queue)
    else:
        try:
            serve(queue, Event())
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()

