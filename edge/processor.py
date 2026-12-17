import os
import json
import time
from datetime import datetime, timezone
import redis
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

MQTT_BROKER = os.getenv("MQTT_BROKER", "mqtt-broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "my-super-secret-token-123")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "smartbuilding")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "energy")

DEFAULT_THRESHOLDS = {
    "power_total": 4600.0,
    "hvac_power": 2200.0,
    "indoor_temp": 27.5,
    "outdoor_temp": 35.0,
    "light_lux": 950.0,
    "occupancy": 20.0
}

def load_thresholds():
    thresholds = dict(DEFAULT_THRESHOLDS)
    try:
        with open("/app/config.json", "r", encoding="utf-8") as f:
            cfg = json.load(f)
        if isinstance(cfg, dict):
            src = cfg.get("thresholds", cfg)
            for k, v in src.items():
                try:
                    thresholds[k] = float(v)
                except Exception:
                    pass
    except Exception:
        pass
    return thresholds

THRESHOLDS = load_thresholds()
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
influx_client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)
mqtt_client = mqtt.Client(client_id="edge-processor")

def parse_ts(ts_raw):
    if not ts_raw:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return datetime.now(timezone.utc)

def write_edge_influx(data):
    try:
        sensor_id = str(data.get("sensor_id", "unknown"))
        sensor_type = str(data.get("type", "unknown"))
        value = float(data.get("value", 0))
        unit = str(data.get("unit", ""))
        ts = parse_ts(data.get("timestamp"))
        point = (
            Point("edge_telemetry")
            .tag("sensor_id", sensor_id)
            .tag("type", sensor_type)
            .tag("unit", unit)
            .field("value", value)
            .time(ts)
        )
        write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=point)
    except Exception as e:
        print(f"[edge-processor] InfluxDB edge write error: {e}", flush=True)

def on_connect(client, userdata, flags, rc):
    print(f"[edge-processor] Connected to MQTT rc={rc}", flush=True)
    client.subscribe("building/sensors/#", qos=1)
    client.subscribe("cloud/commands", qos=1)

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return

    if msg.topic == "cloud/commands":
        print(f"[edge-processor] Cloud command received: {payload}", flush=True)
        try:
            redis_client.set("edge:last_command", json.dumps(payload))
            redis_client.lpush("edge:commands_history", json.dumps(payload))
            redis_client.ltrim("edge:commands_history", 0, 99)
        except Exception as e:
            print(f"[edge-processor] Redis command save error: {e}", flush=True)
        ack = {
            "ack": True,
            "command": payload,
            "edge_timestamp": datetime.now(timezone.utc).isoformat()
        }
        client.publish("building/commands/ack", json.dumps(ack), qos=1)
        return

    if not isinstance(payload, dict):
        return

    sensor_id = str(payload.get("sensor_id", msg.topic.split("/")[-1]))
    sensor_type = str(payload.get("type", "unknown"))
    try:
        value = float(payload.get("value", 0))
    except Exception:
        value = 0.0

    processed = dict(payload)
    processed["topic"] = msg.topic
    processed["edge_processed"] = True
    processed["edge_timestamp"] = time.time()

    threshold = THRESHOLDS.get(sensor_id)
    is_alert = threshold is not None and value > threshold
    processed["alert"] = is_alert
    processed["threshold"] = threshold

    try:
        redis_client.set(f"edge:sensor:{sensor_id}", json.dumps(processed))
        redis_client.set("edge:latest", json.dumps(processed))
        redis_client.lpush("edge:history", json.dumps(processed))
        redis_client.ltrim("edge:history", 0, 199)
    except Exception as e:
        print(f"[edge-processor] Redis error: {e}", flush=True)

    write_edge_influx(processed)
    client.publish("cloud/telemetry", json.dumps(processed), qos=1)

    if is_alert:
        alert_payload = {
            "sensor_id": sensor_id,
            "type": sensor_type,
            "value": value,
            "unit": processed.get("unit", ""),
            "threshold": threshold,
            "message": f"{sensor_id} exceeded threshold: {value} > {threshold}",
            "timestamp": processed.get("timestamp") or datetime.now(timezone.utc).isoformat(),
            "topic": msg.topic
        }
        client.publish("building/alerts", json.dumps(alert_payload), qos=1)
        print(f"[edge-processor][ALERT] {alert_payload}", flush=True)

    print(f"[edge-processor] Processed {msg.topic}: value={value} alert={is_alert}", flush=True)

def main():
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    while True:
        try:
            mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            break
        except Exception as e:
            print(f"[edge-processor] Waiting for MQTT... {e}", flush=True)
            time.sleep(2)
    mqtt_client.loop_forever()

if __name__ == "__main__":
    main()