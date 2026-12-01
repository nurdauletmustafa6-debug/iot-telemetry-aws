import json, os, random, time
from decimal import Decimal
import boto3

devices = boto3.resource("dynamodb").Table("iot-devices")
sqs = boto3.client("sqs")
s3 = boto3.client("s3")
QUEUE, BUCKET, STEP = os.environ["QUEUE_URL"], os.environ["BUCKET"], 5


def handler(event, context):
    state, devs, loaded, raw = {}, [], 0, []
    while context.get_remaining_time_in_millis() > (STEP + 4) * 1000:
        t0 = time.time()
        if t0 - loaded > 4:
            devs, loaded = devices.scan()["Items"], t0
        entries = []
        for d in devs:
            if not d.get("active", True):
                continue
            dev = d["device_id"]
            s = state.get(dev)
            if s is None:
                s = state[dev] = {"base": float(d.get("sim_base", random.uniform(48, 60))),
                                  "bat": float(d.get("sim_bat", random.uniform(70, 100))), "hot": 0}
            act = d.pop("pending", None)
            if act:
                devices.update_item(Key={"device_id": dev}, UpdateExpression="REMOVE pending")
                if act == "overheat":
                    s["hot"] = 3
                elif act == "lowbattery":
                    s["bat"] = float(d.get("battery_min", 15)) - 5
                elif act == "recharge":
                    s["bat"] = 100.0
            elif random.random() < 0.0001:
                s["hot"] = 2
            temp = s["base"] + random.gauss(0, 1.0)
            if s["hot"] > 0:
                temp = float(d.get("temp_max", 70)) + random.uniform(6, 14)
                s["hot"] -= 1
            s["bat"] = max(0.0, s["bat"] - random.uniform(0, 0.004))
            msg = {"device_id": dev, "ts": int(time.time() * 1000), "temp": round(temp, 1),
                   "humidity": round(40 + random.gauss(0, 2), 1), "battery": round(s["bat"], 1)}
            raw.append(msg)
            entries.append({"Id": str(len(entries)), "MessageBody": json.dumps(msg)})
        for i in range(0, len(entries), 10):
            sqs.send_message_batch(QueueUrl=QUEUE, Entries=entries[i:i + 10])
        time.sleep(max(0, STEP - (time.time() - t0)))
    for dev, s in state.items():
        try:
            devices.update_item(Key={"device_id": dev}, UpdateExpression="SET sim_base = :b, sim_bat = :t",
                                ConditionExpression="attribute_exists(device_id)",
                                ExpressionAttributeValues={":b": Decimal(str(round(s["base"], 2))),
                                                           ":t": Decimal(str(round(s["bat"], 2)))})
        except devices.meta.client.exceptions.ConditionalCheckFailedException:
            pass
    if raw:
        key = time.strftime("raw/date=%Y-%m-%d/hour=%H/%M%S.jsonl", time.gmtime())
        s3.put_object(Bucket=BUCKET, Key=key, Body="\n".join(json.dumps(r) for r in raw).encode())
    return {"sent": len(raw)}
