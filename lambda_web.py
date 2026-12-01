import base64, csv, hmac, io, json, os, re, time
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key

ddb = boto3.resource("dynamodb")
table = ddb.Table(os.environ["TABLE"])
devices = ddb.Table(os.environ["DEVICES"])
events, lam, sqs = boto3.client("events"), boto3.client("lambda"), boto3.client("sqs")
E = os.environ
PAGE = open(os.path.join(os.path.dirname(__file__), "index.html"), encoding="utf-8").read()


def conv(o):
    if isinstance(o, Decimal):
        return float(o)
    raise TypeError


def out(code, data):
    return {"statusCode": code, "headers": {"Content-Type": "application/json", "Cache-Control": "no-store"},
            "body": json.dumps(data, default=conv, ensure_ascii=False)}


def num(v, lo, hi, default):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return Decimal(str(default))
    return Decimal(str(min(max(v, lo), hi)))


def system():
    rule = events.describe_rule(Name=E["RULE"])["State"] == "ENABLED"
    st = lam.get_event_source_mapping(UUID=E["MAPPING"])["State"]
    q = sqs.get_queue_attributes(QueueUrl=E["QUEUE_URL"], AttributeNames=["ApproximateNumberOfMessages"])
    return {"stream": rule, "processing": st, "queue": int(q["Attributes"]["ApproximateNumberOfMessages"])}


def rows(dev, minutes):
    since = int(time.time() * 1000) - minutes * 60000
    if dev:
        kw = {"IndexName": "dev-ts", "KeyConditionExpression": Key("device_id").eq(dev) & Key("ts").gte(since)}
    else:
        kw = {"KeyConditionExpression": Key("pk").eq("all") & Key("sk").gte("%013d" % since)}
    items = []
    for _ in range(20):
        r = table.query(**kw)
        items += r["Items"]
        if "LastEvaluatedKey" not in r:
            break
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
    return items


def thin(items, n=300):
    if len(items) <= n:
        return items
    k, res = -(-len(items) // n), []
    for i in range(0, len(items), k):
        g = items[i:i + k]
        res.append({"ts": g[0]["ts"], "anomaly": ",".join(sorted({a for x in g for a in x["anomaly"].split(",") if a})),
                    **{f: sum(float(x[f]) for x in g) / len(g) for f in ("temp", "humidity", "battery")}})
    return res


def handler(event, context):
    path = event.get("rawPath", "/")
    method = event.get("requestContext", {}).get("http", {}).get("method", "GET")
    qs = event.get("queryStringParameters") or {}
    body = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode()
    try:
        data = json.loads(body)
    except ValueError:
        data = {}
    admin = hmac.compare_digest((event.get("headers") or {}).get("x-admin-key", ""), E["ADMIN_PASSWORD"])

    if path == "/api":
        r = table.query(KeyConditionExpression=Key("pk").eq("all"), ScanIndexForward=False, Limit=400)
        inc = table.query(KeyConditionExpression=Key("pk").eq("inc"), ScanIndexForward=False, Limit=30)
        return out(200, {"items": r["Items"][::-1], "devices": devices.scan()["Items"], "incidents": inc["Items"],
                         "system": system(), "now": int(time.time() * 1000)})

    if path == "/api/history":
        try:
            items = rows(qs.get("device", ""), min(int(qs.get("minutes", 60)), 1440))
        except Exception:
            return out(503, {"error": "History index is still building, try again in a minute"})
        return out(200, {"points": thin(sorted(items, key=lambda x: x["ts"]))})

    if path == "/api/export":
        dev = qs.get("device", "")
        items = sorted(rows(dev, min(int(qs.get("minutes", 60)), 1440 if dev else 360)), key=lambda x: x["ts"])
        f = io.StringIO()
        w = csv.writer(f)
        w.writerow(["time_utc", "device_id", "temperature_c", "humidity_pct", "battery_pct", "anomaly"])
        for x in items:
            w.writerow([time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(int(x["ts"]) / 1000)), x["device_id"],
                        x["temp"], x["humidity"], x["battery"], x["anomaly"]])
        name = "telemetry_%s_%s.csv" % (dev or "all", time.strftime("%Y%m%d_%H%M"))
        return {"statusCode": 200, "body": "﻿" + f.getvalue(),
                "headers": {"Content-Type": "text/csv; charset=utf-8",
                            "Content-Disposition": "attachment; filename=" + name}}

    if path.startswith("/api/") and method != "GET" and not admin:
        if path == "/api/login":
            return out(401, {"error": "Wrong password"})
        return out(401, {"error": "Log in to control the system"})

    if path == "/api/login":
        return out(200, {"ok": True})

    if path == "/api/system" and method == "POST":
        if "stream" in data:
            (events.enable_rule if data["stream"] else events.disable_rule)(Name=E["RULE"])
        if "processing" in data:
            lam.update_event_source_mapping(UUID=E["MAPPING"], Enabled=bool(data["processing"]))
        return out(200, system())

    m = re.fullmatch(r"/api/incidents/(\d{13})/(sensor-\d{3})", path)
    if m and method == "PATCH":
        r = table.update_item(Key={"pk": "inc", "sk": "%s#%s" % m.groups()},
                              UpdateExpression="SET #s = :s, ack_at = :t", ExpressionAttributeNames={"#s": "status"},
                              ExpressionAttributeValues={":s": "ack", ":t": int(time.time() * 1000)},
                              ConditionExpression="attribute_exists(sk)", ReturnValues="ALL_NEW")
        return out(200, r["Attributes"])

    if path == "/api/devices" and method == "POST":
        name = str(data.get("name", "")).strip()[:60]
        if not name:
            return out(400, {"error": "Enter a sensor name"})
        ids = [d["device_id"] for d in devices.scan()["Items"]]
        n = 1
        while "sensor-%03d" % n in ids:
            n += 1
        item = {"device_id": "sensor-%03d" % n, "name": name,
                "location": str(data.get("location", "")).strip()[:60] or "-",
                "temp_max": num(data.get("temp_max"), 30, 120, 70),
                "battery_min": num(data.get("battery_min"), 1, 90, 15),
                "active": True, "created": int(time.time() * 1000)}
        devices.put_item(Item=item)
        return out(201, item)

    m = re.fullmatch(r"/api/devices/(sensor-\d{3})", path)
    if m:
        dev = m.group(1)
        if method == "DELETE":
            devices.delete_item(Key={"device_id": dev})
            return out(200, {"deleted": dev})
        if method == "PATCH":
            sets, vals = [], {}
            if "active" in data:
                sets.append("active = :a"); vals[":a"] = bool(data["active"])
            if data.get("action") in ("overheat", "lowbattery", "recharge"):
                sets.append("pending = :p"); vals[":p"] = data["action"]
            if "temp_max" in data:
                sets.append("temp_max = :t"); vals[":t"] = num(data["temp_max"], 30, 120, 70)
            if "battery_min" in data:
                sets.append("battery_min = :b"); vals[":b"] = num(data["battery_min"], 1, 90, 15)
            if not sets:
                return out(400, {"error": "Nothing to change"})
            r = devices.update_item(Key={"device_id": dev}, UpdateExpression="SET " + ", ".join(sets),
                                    ExpressionAttributeValues=vals, ConditionExpression="attribute_exists(device_id)",
                                    ReturnValues="ALL_NEW")
            return out(200, r["Attributes"])

    if path.startswith("/api"):
        return out(404, {"error": "Not found"})
    return {"statusCode": 200, "headers": {"Content-Type": "text/html; charset=utf-8"}, "body": PAGE}
