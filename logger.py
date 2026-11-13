#!/usr/bin/env python3
"""Read a BME680 on I2C and append one CSV row on a fixed interval.

Station's server reads this same file. The script tries I2C address 0x76,
then 0x77. Gas resistance stays blank until the heater is stable.
"""

import csv
import os
import time
from datetime import datetime, timezone

import bme680

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get("BME_CSV", os.path.join(HERE, "data", "readings.csv"))
INTERVAL_SECONDS = float(os.environ.get("BME_INTERVAL", "60"))

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]


def make_sensor():
    try:
        sensor = bme680.BME680(bme680.I2C_ADDR_PRIMARY)
    except (RuntimeError, OSError):
        sensor = bme680.BME680(bme680.I2C_ADDR_SECONDARY)

    sensor.set_humidity_oversample(bme680.OS_2X)
    sensor.set_pressure_oversample(bme680.OS_4X)
    sensor.set_temperature_oversample(bme680.OS_8X)
    sensor.set_filter(bme680.FILTER_SIZE_3)
    sensor.set_gas_status(bme680.ENABLE_GAS_MEAS)
    sensor.set_gas_heater_temperature(320)
    sensor.set_gas_heater_duration(150)
    sensor.select_gas_heater_profile(0)
    return sensor


def ensure_csv_header():
    os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
    if os.path.exists(CSV_PATH) and os.path.getsize(CSV_PATH) > 0:
        return
    with open(CSV_PATH, "w", newline="") as handle:
        csv.writer(handle).writerow(HEADER)


def main():
    ensure_csv_header()
    sensor = None
    while sensor is None:
        try:
            sensor = make_sensor()
        except (RuntimeError, OSError) as error:
            print("BME680 not ready: %s" % error, flush=True)
            time.sleep(5)
    print("logging to %s every %ss" % (CSV_PATH, INTERVAL_SECONDS), flush=True)
    while True:
        if sensor.get_sensor_data():
            row = [
                datetime.now(timezone.utc).isoformat(),
                round(sensor.data.temperature, 2),
                round(sensor.data.humidity, 2),
                round(sensor.data.pressure, 2),
                round(sensor.data.gas_resistance) if sensor.data.heat_stable else "",
            ]
            with open(CSV_PATH, "a", newline="") as handle:
                csv.writer(handle).writerow(row)
            print(row, flush=True)
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
