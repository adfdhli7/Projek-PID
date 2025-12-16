import json
from kafka import KafkaConsumer
from notifier import send_telegram, send_email
from config import KAFKA_BOOTSTRAP, TOPIC_ALERTS

consumer = KafkaConsumer(
    TOPIC_ALERTS,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset="latest",
    group_id="alert-handler-group"
)

def format_alert(a):
    code = a.get("alert_code")
    reason = a.get("reason")
    t = a.get("timestamp")
    telem = a.get("telemetry", {})
    return f"[{code}] {reason}\nTelemetry: {telem}\nTime: {t}"

def run():
    print("Alert handler started")
    for m in consumer:
        alert = m.value
        text = format_alert(alert)
        print("ALERT:", text)
        send_telegram(text)
        send_email(f"Server Room Alert: {alert.get('alert_code')}", text)
        # optionally save to DB/log file for dashboard history
        with open("alerts.log", "a") as f:
            f.write(json.dumps(alert) + "\n")

if __name__ == "__main__":
    run()