import time
import random
import json
from datetime import datetime

# If running on Raspberry Pi with real sensors, uncomment and configure below
# import Adafruit_DHT
# import RPi.GPIO as GPIO
# from w1thermsensor import W1ThermSensor

class SensorReader:
    def __init__(self, simulate=False):
        self.simulate = simulate
        # setup sensor pins if not simulate

    def read_temperature_humidity(self):
        if self.simulate:
            t = round(random.uniform(24, 45), 2)
            h = round(random.uniform(25, 90), 2)
            return t, h
        # real sensor code example:
        # humidity, temperature = Adafruit_DHT.read_retry(Adafruit_DHT.DHT22, DHT_PIN)
        # return temperature, humidity

    def read_smoke(self):
        if self.simulate:
            # MQ2 raw analogish value
            return int(random.uniform(50, 600))
        # real: get from ADC MCP3008 or similar

    def read_cooling_status(self):
        if self.simulate:
            return 1 if random.random() > 0.05 else 0 # mostly ok
        # real: check relay / current sensor / reed switch

    def read_all(self):
        t, h = self.read_temperature_humidity()
        smoke = self.read_smoke()
        cooling = self.read_cooling_status()
        return {
            "temperature": t,
            "humidity": h,
            "smoke": smoke,
            "cooling_status": cooling,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }

if __name__ == "__main__":
    s = SensorReader(simulate=True)
    for _ in range(3):
        print(json.dumps(s.read_all()))
        time.sleep(1)
