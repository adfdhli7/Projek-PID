from flask import Flask, render_template
from flask_socketio import SocketIO
from kafka import KafkaConsumer
import json
import threading

app = Flask(__name__)
socketio = SocketIO(app, async_mode="threading", cors_allowed_origins="*")

@app.route('/')
def index():
    return app.send_static_file('index.html')


# ===============================
# TELEMETRY CONSUMER
# ===============================
def consume_telemetry():
    consumer = KafkaConsumer(
        "telemetry",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        group_id="dashboard-telemetry"
    )
    print("[dashboard] telemetry consumer started")

    for msg in consumer:
        data = msg.value
        print("[dashboard] Received telemetry:", data)

        # =======================
        # NORMALISASI KEY
        # =======================
        normalized = {
            "temp": (
                data.get("temp") or 
                data.get("temperature") or 
                data.get("temperature_c") or 
                data.get("suhu")
            ),
            "humidity": (
                data.get("humidity") or 
                data.get("hum") or 
                data.get("kelembapan")
            ),
            "smoke": (
                data.get("smoke") or 
                data.get("smoke_status") or 
                data.get("smoke_detect") or 
                data.get("smoke_level")
            ),
            "raw": data  # optional untuk debug
        }

        print("[dashboard] Emitting normalized telemetry:", normalized)
        socketio.emit("telemetry", normalized)


# ===============================
# ALERT CONSUMER
# ===============================
def consume_alerts():
    consumer = KafkaConsumer(
        "alerts",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        group_id="dashboard-alerts"
    )
    print("[dashboard] alert consumer started")

    for msg in consumer:
        print("[dashboard] Received alert:", msg.value)
        socketio.emit("alert", msg.value)


# ===============================
# MAIN
# ===============================
if __name__ == '__main__':
    threading.Thread(target=consume_telemetry, daemon=True).start()
    threading.Thread(target=consume_alerts, daemon=True).start()
    socketio.run(app, host="0.0.0.0", port=5000)
