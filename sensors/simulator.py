import os
import json
import time
import random
import math
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

MQTT_BROKER = os.getenv("MQTT_BROKER", "mqtt-broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
UPDATE_INTERVAL = float(os.getenv("UPDATE_INTERVAL", "2"))

random.seed(42)
cycle = 0

def daily_factor(hour):
    return math.sin((hour - 6) * math.pi / 12)

def generate_all():
    global cycle
    cycle += 1
    now = datetime.now(timezone.utc)
    hour = now.hour + now.minute / 60.0
    factor = daily_factor(hour)
    day_part = 1 if 7 <= now.hour <= 22 else 0

    occupancy = max(0, int(random.gauss(8 if day_part else 0.5, 2)))
    outdoor_temp = round(12 + 8 * factor + random.gauss(0, 0.4), 2)
    indoor_temp = round(22 + 4 * factor + 0.03 * occupancy + random.gauss(0, 0.2), 2)
    light_lux = round(max(0, (150 + 650 * max(0, factor)) * day_part + random.gauss(0, 15)), 1)
    hvac_power = round(max(0, 800 + 60 * occupancy + abs(indoor_temp - 22) * 150), 1)

    power_base = 1800 + 500 * day_part + 35 * occupancy + 0.3 * hvac_power
    power_total = power_base + random.gauss(0, 60)

    if cycle % 15 == 0:
        power_total += random.uniform(1200, 1800)

    power_total = round(max(0, power_total), 1)

    return {
        "power_total": {"type": "power", "value": power_total, "unit": "W"},
        "indoor_temp": {"type": "temperature", "value": indoor_temp, "unit": "C"},
        "outdoor_temp": {"type": "temperature", "value": outdoor_temp, "unit": "C"},
        "light_lux": {"type": "light", "value": light_lux, "unit": "lux"},
        "occupancy": {"type": "occupancy", "value": occupancy, "unit": "persons"},
        "hvac_power": {"type": "power", "value": hvac_power, "unit": "W"},
    }

def on_connect(client, userdata, flags, rc):
    print(f"[SENSORS] Connected to MQTT {MQTT_BROKER}:{MQTT_PORT} rc={rc}", flush=True)

def main():
    client = mqtt.Client(client_id="iot-sensor-simulator")
    client.on_connect = on_connect
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_start()

    try:
        while True:
            batch = generate_all()
            ts = datetime.now(timezone.utc).isoformat()
            for sensor_id, info in batch.items():
                payload = {
                    "sensor_id": sensor_id,
                    "type": info["type"],
                    "value": info["value"],
                    "unit": info["unit"],
                    "timestamp": ts,
                }
                topic = f"building/sensors/{sensor_id}"
                client.publish(topic, json.dumps(payload), qos=0)
            print(f"[SENSORS] Published cycle={cycle}: power={batch['power_total']['value']}W "
                  f"T={batch['indoor_temp']['value']}C occ={batch['occupancy']['value']}", flush=True)
            time.sleep(UPDATE_INTERVAL)
    except KeyboardInterrupt:
        print("[SENSORS] Shutting down...", flush=True)
    finally:
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    main()
