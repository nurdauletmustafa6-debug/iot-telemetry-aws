import json, os, time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import boto3

ddb = boto3.resource("dynamodb")
table = ddb.Table(os.environ["TABLE"])
devices = ddb.Table(os.environ["DEVICES"])
sns = boto3.client("sns")
TOPIC = os.environ.get("TOPIC")
SITE = os.environ.get("SITE_URL", "")
TZ = timezone(timedelta(hours=5))
WHY = {"temp": "overheating", "battery": "low battery"}


def handler(event, context):
    cfg = {d["device_id"]: d for d in devices.scan()["Items"]}
    seen = {}
    with table.batch_writer() as w:
        for r in event["Records"]:
            d = json.loads(r["body"], parse_float=Decimal)
            c = cfg.get(d["device_id"])
            if c is None:
                continue
            reasons = []
            if d["temp"] > c.get("temp_max", 70):
                reasons.append("temp")
            if d["battery"] < c.get("battery_min", 15):
                reasons.append("battery")
            d.update(pk="all", sk="%013d#%s" % (d["ts"], d["device_id"]),
                     anomaly=",".join(reasons), expires=int(time.time()) + 86400)
            w.put_item(Item=d)
            s = seen.setdefault(d["device_id"], {"any": set(), "last": None, "hit": {}})
            s["any"].update(reasons)
            for x in reasons:
                s["hit"].setdefault(x, d)
            if s["last"] is None or d["ts"] > s["last"][0]["ts"]:
                s["last"] = (d, reasons)

    for dev, s in seen.items():
        c = cfg[dev]
        prev = set(filter(None, c.get("alert_state", "").split(",")))
        new = sorted(s["any"] - prev)
        cur = ",".join(sorted(s["last"][1]))
        if cur != c.get("alert_state", ""):
            try:
                devices.update_item(Key={"device_id": dev}, UpdateExpression="SET alert_state = :s",
                                    ConditionExpression="attribute_exists(device_id)",
                                    ExpressionAttributeValues={":s": cur})
            except devices.meta.client.exceptions.ConditionalCheckFailedException:
                continue
        if not new:
            continue
        d = s["hit"][new[0]]
        table.put_item(Item={"pk": "inc", "sk": "%013d#%s" % (d["ts"], dev), "dev": dev, "at": d["ts"],
                             "name": c.get("name", dev), "location": c.get("location", "-"),
                             "reasons": ",".join(new), "temp": d["temp"], "battery": d["battery"],
                             "status": "open"})
        if not TOPIC:
            continue
        when = datetime.fromtimestamp(int(d["ts"]) / 1000, TZ).strftime("%d.%m.%Y %H:%M:%S")
        body = "\n".join([
            "An anomaly was detected on a sensor.",
            "",
            "Sensor: %s (%s)" % (c.get("name", dev), dev),
            "Location: %s" % c.get("location", "-"),
            "Problem: %s" % ", ".join(WHY[x] for x in new),
            "Temperature: %s °C (threshold %s °C)" % (d["temp"], c.get("temp_max", 70)),
            "Battery: %s %% (minimum %s %%)" % (d["battery"], c.get("battery_min", 15)),
            "Time: %s (UTC+5)" % when,
            "",
            "The incident was added to the log. Acknowledge it on the monitoring dashboard:",
            SITE,
        ])
        sns.publish(TopicArn=TOPIC, Subject=("IoT ALERT: %s - %s" % (dev, "/".join(new)))[:100], Message=body)
    return {"devices": len(seen)}
