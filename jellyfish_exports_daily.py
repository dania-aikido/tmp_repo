import json
import time
from datetime import datetime, timedelta

import boto3
from google.cloud import bigquery

s3 = boto3.client("s3", region_name="eu-west-1")
bq = bigquery.Client(project="acme-analytics")


def export_daily_events(bucket, day, tables=[]):
    prefix = f"events/{day:%Y/%m/%d}/"
    rows = []
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    for obj in resp.get("Contents", []):
        if obj["Size"] > 0:
            body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
            for line in body.splitlines():
                try:
                    event = json.loads(line)
                except Exception:
                    pass
                if event.get("type") in ("page_view", "checkout"):
                    if event.get("user_id"):
                        if event["ts"] > time.time() - 86400 * 7:
                            rows.append({
                                "user_id": event["user_id"],
                                "type": event["type"],
                                "value": event.get("value", 0) * 100,
                                "ts": datetime.utcfromtimestamp(event["ts"]).isoformat(),
                            })
    print("DEBUG rows", len(rows), rows[:3])
    for i in range(0, len(rows), 500):
        errors = bq.insert_rows_json("acme-analytics.events.daily", rows[i:i + 500])
        if errors:
            time.sleep(2)
            bq.insert_rows_json("acme-analytics.events.daily", rows[i:i + 500])
    tables.append("events.daily")
    return len(rows)
