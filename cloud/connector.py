import os
import json
import time
from datetime import datetime, timezone
import paho.mqtt.client as mqtt
from flask import Flask, jsonify, request, Response
from influxdb_client import InfluxDBClient, Point, WriteOptions

MQTT_BROKER = os.getenv("MQTT_BROKER", "mqtt-broker")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
INFLUX_URL = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUXDB_TOKEN", "my-super-secret-token-123")
INFLUX_ORG = os.getenv("INFLUXDB_ORG", "smartbuilding")
INFLUX_BUCKET = os.getenv("INFLUXDB_BUCKET", "energy")

app = Flask(__name__)
influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx.write_api(write_options=WriteOptions(batch_size=1, flush_interval=500))
query_api = influx.query_api()

stats = {
    "telemetry_received": 0,
    "alerts_received": 0,
    "commands_sent": 0,
    "last_telemetry": None,
    "last_alert": None,
    "recent_alerts": []
}

mqtt_client = mqtt.Client(client_id="cloud-connector")

def ingest_point(data, measurement="cloud_telemetry"):
    sensor_id = data.get("sensor_id", "unknown")
    value = float(data.get("value", 0))
    ts_raw = data.get("timestamp")
    ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")) if ts_raw else datetime.now(timezone.utc)
    point = (
        Point(measurement)
        .tag("sensor_id", sensor_id)
        .field("value", value)
        .time(ts)
    )
    try:
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
    except Exception as e:
        print(f"[CLOUD] Influx error: {e}", flush=True)

def on_mqtt_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return

    if msg.topic == "cloud/telemetry":
        stats["telemetry_received"] += 1
        stats["last_telemetry"] = payload
        ingest_point(payload, "cloud_telemetry")
    elif msg.topic == "building/alerts":
        stats["alerts_received"] += 1
        stats["last_alert"] = payload
        stats["recent_alerts"].append(payload)
        stats["recent_alerts"] = stats["recent_alerts"][-10:]
        ingest_point({
            "sensor_id": "alert_power_spike",
            "value": payload.get("value", 0),
            "timestamp": payload.get("timestamp")
        }, "cloud_alerts")
        print(f"[CLOUD][ALERT] {payload}", flush=True)

def start_mqtt():
    mqtt_client.on_message = on_mqtt_message
    while True:
        try:
            mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            break
        except Exception as e:
            print(f"[CLOUD] Waiting for MQTT... {e}", flush=True)
            time.sleep(2)
    mqtt_client.subscribe("cloud/telemetry", qos=1)
    mqtt_client.subscribe("building/alerts", qos=1)
    mqtt_client.loop_start()
    print("[CLOUD] MQTT connected, subscribed cloud/telemetry & building/alerts", flush=True)

@app.route("/api/health")
def health():
    return jsonify({"status": "ok", "service": "cloud-connector"})

@app.route("/api/ingest", methods=["POST"])
def api_ingest():
    data = request.get_json(force=True, silent=True)
    if not data:
        return jsonify({"error": "invalid json"}), 400
    ingest_point(data, "cloud_telemetry")
    stats["telemetry_received"] += 1
    stats["last_telemetry"] = data
    return jsonify({"status": "ingested"})

@app.route("/api/sensors/<sensor_id>/data")
def sensor_data(sensor_id):
    time_range = request.args.get("range", "15m")
    query = f'''
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -{time_range})
  |> filter(fn: (r) => r["_measurement"] == "cloud_telemetry")
  |> filter(fn: (r) => r["sensor_id"] == "{sensor_id}")
  |> filter(fn: (r) => r["_field"] == "value")
  |> aggregateWindow(every: 10s, fn: mean, createEmpty: false)
'''
    try:
        tables = query_api.query(query=query, org=INFLUX_ORG)
        points = []
        for table in tables:
            for rec in table.records:
                points.append({
                    "time": rec.get_time().isoformat(),
                    "value": rec.get_value()
                })
        return jsonify(points)
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/dashboard/summary")
def dashboard_summary():
    q_power = f'''
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -15m)
  |> filter(fn: (r) => r["_measurement"] == "cloud_telemetry" and r["sensor_id"] == "power_total")
  |> last()
'''
    q_temp = f'''
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: -15m)
  |> filter(fn: (r) => r["_measurement"] == "cloud_telemetry" and r["sensor_id"] == "indoor_temp")
  |> last()
'''
    def last_val(q):
        try:
            t = query_api.query(query=q, org=INFLUX_ORG)
            vals = [r.get_value() for tab in t for r in tab.records]
            return vals[-1] if vals else None
        except Exception:
            return None

    return jsonify({
        "power_now_w": last_val(q_power),
        "indoor_temp_c": last_val(q_temp),
        "telemetry_received": stats["telemetry_received"],
        "alerts_received": stats["alerts_received"],
        "commands_sent": stats["commands_sent"],
        "last_telemetry": stats["last_telemetry"],
        "recent_alerts": stats["recent_alerts"],
        "cloud_time": datetime.now(timezone.utc).isoformat()
    })

@app.route("/api/command", methods=["POST"])
def send_command():
    data = request.get_json(force=True, silent=True) or {}
    cmd = {
        "command": data.get("command", "optimize_energy"),
        "params": data.get("params", {}),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    mqtt_client.publish("cloud/commands", json.dumps(cmd), qos=1)
    stats["commands_sent"] += 1
    return jsonify({"status": "sent", "command": cmd})

@app.route("/")
def index():
    return Response("""
<!doctype html>
<html lang="uk">
<head>
<meta charset="utf-8">
<title>Smart Building Cloud Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
body{font-family:Arial,sans-serif;background:#0f172a;color:#e2e8f0;margin:20px}
.cards{display:flex;gap:15px;flex-wrap:wrap}
.card{background:#1e293b;padding:15px 20px;border-radius:10px;min-width:180px}
.card h3{margin:0 0 8px;font-size:14px;color:#94a3b8}
.card .val{font-size:24px;font-weight:bold;color:#38bdf8}
canvas{background:#1e293b;border-radius:10px;margin-top:20px;padding:10px}
button{background:#2563eb;color:#fff;border:0;padding:10px 16px;border-radius:8px;cursor:pointer;margin-top:15px}
button:hover{background:#1d4ed8}
</style>
</head>
<body>
<h1>Smart Building — Cloud Dashboard (Variant 2)</h1>
<div class="cards">
  <div class="card"><h3>Power now</h3><div class="val" id="power">-</div></div>
  <div class="card"><h3>Indoor temp</h3><div class="val" id="temp">-</div></div>
  <div class="card"><h3>Telemetry received</h3><div class="val" id="tel">-</div></div>
  <div class="card"><h3>Alerts</h3><div class="val" id="alerts">-</div></div>
  <div class="card"><h3>Commands sent</h3><div class="val" id="cmds">-</div></div>
</div>
<button onclick="sendCmd('optimize_energy')">Send Cloud Command: optimize_energy</button>
<canvas id="chart" height="80"></canvas>
<script>
const ctx = document.getElementById('chart').getContext('2d');
const chart = new Chart(ctx, {
  type: 'line',
  data: {labels: [], datasets: [
    {label: 'Power (W)', data: [], borderColor: '#38bdf8', tension: 0.3, yAxisID: 'y'},
    {label: 'Indoor Temp (C)', data: [], borderColor: '#f97316', tension: 0.3, yAxisID: 'y1'}
  ]},
  options: {
    responsive: true,
    scales: {
      y: {type: 'linear', display: true, position: 'left', beginAtZero: false},
      y1: {type: 'linear', display: true, position: 'right', beginAtZero: false, grid: {drawOnChartArea: false}}
    }
  }
});
async function refresh() {
  const s = await (await fetch('/api/dashboard/summary')).json();
  document.getElementById('power').textContent = s.power_now_w ? s.power_now_w.toFixed(1)+' W' : '-';
  document.getElementById('temp').textContent = s.indoor_temp_c ? s.indoor_temp_c.toFixed(1)+' °C' : '-';
  document.getElementById('tel').textContent = s.telemetry_received;
  document.getElementById('alerts').textContent = s.alerts_received;
  document.getElementById('cmds').textContent = s.commands_sent;

  const p = await (await fetch('/api/sensors/power_total/data?range=10m')).json();
  const t = await (await fetch('/api/sensors/indoor_temp/data?range=10m')).json();
  const mapT = {};
  t.forEach(x => { mapT[x.time.substring(11,19)] = x.value; });
  chart.data.labels = p.map(x => x.time.substring(11,19));
  chart.data.datasets[0].data = p.map(x => x.value);
  chart.data.datasets[1].data = chart.data.labels.map(lbl => mapT[lbl] ?? null);
  chart.update();
}
async function sendCmd(cmd) {
  await fetch('/api/command', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({command: cmd})});
  refresh();
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
""", mimetype="text/html")

if __name__ == "__main__":
    start_mqtt()
    app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)
