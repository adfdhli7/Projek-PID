import json
import time
from kafka import KafkaProducer
from sensors import SensorReader
import sys
import os

# Biar config bisa di-import
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import KAFKA_BOOTSTRAP, TOPIC_TELEMETRY

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def run(simulate=True, interval=2):
    reader = SensorReader(simulate=simulate)

    try:
        while True:
            raw = reader.read_all()
            
            data = {
                "temperature_c": raw.get("temperature_c") or raw.get("temperature") or 0,
                "humidity": raw.get("humidity") or 0,
                "smoke": raw.get("smoke") or 0,
                "cooling_failure": raw.get("cooling_failure") or 0
            }

            # Kirim ke Kafka
            producer.send(TOPIC_TELEMETRY, value=data)
            producer.flush()

            print("Sent:", data)
            time.sleep(interval)

    except KeyboardInterrupt:
        print("Stopping producer...")

if __name__ == "__main__":
    run(simulate=True, interval=3)
