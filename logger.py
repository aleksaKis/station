#!/usr/bin/env python3
"""Read a BME680 on I2C and append one CSV row on a fixed interval.

Station's server reads this same file. The script tries I2C address 0x76,
then 0x77. Gas resistance stays blank until the heater is stable.
"""

import csv
import io
import os
import signal
import threading
import time
from datetime import datetime, timezone

import bme680
import smbus2

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get("BME_CSV", os.path.join(HERE, "data", "readings.csv"))
INTERVAL_SECONDS = max(1.0, float(os.environ.get("BME_INTERVAL", "60")))
REINIT_AFTER_ERRORS = 3

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]
_stop = threading.Event()


def _handle_signal(signum, _frame):
    print("received signal %s, stopping" % signum, flush=True)
    _stop.set()


def close_bus(bus):
    if bus is None:
        return
    try:
        bus.close()
    except OSError:
        pass


def make_sensor():
    bus = smbus2.SMBus(1)
    try:
        try:
            sensor = bme680.BME680(bme680.I2C_ADDR_PRIMARY, i2c_device=bus)
        except (RuntimeError, OSError):
            sensor = bme680.BME680(bme680.I2C_ADDR_SECONDARY, i2c_device=bus)

        sensor.set_humidity_oversample(bme680.OS_2X)
        sensor.set_pressure_oversample(bme680.OS_4X)
        sensor.set_temperature_oversample(bme680.OS_8X)
        sensor.set_filter(bme680.FILTER_SIZE_3)
        sensor.set_gas_status(bme680.ENABLE_GAS_MEAS)
        sensor.set_gas_heater_temperature(320)
        sensor.set_gas_heater_duration(150)
        sensor.select_gas_heater_profile(0)
        return sensor, bus
    except Exception:
        close_bus(bus)
        raise


def ensure_csv_header():
    os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
    if os.path.exists(CSV_PATH) and os.path.getsize(CSV_PATH) > 0:
        return
    with open(CSV_PATH, "w", newline="") as handle:
        csv.writer(handle).writerow(HEADER)


def append_row(row):
    buf = io.StringIO()
    csv.writer(buf).writerow(row)
    line = buf.getvalue()
    with open(CSV_PATH, "a", newline="") as handle:
        handle.write(line)
        handle.flush()


def connect_sensor():
    while not _stop.is_set():
        try:
            return make_sensor()
        except (RuntimeError, OSError) as error:
            print("BME680 not ready: %s" % error, flush=True)
            _stop.wait(5.0)
    return None, None


def main():
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    ensure_csv_header()

    sensor, bus = connect_sensor()
    if sensor is None:
        return

    print("logging to %s every %ss" % (CSV_PATH, INTERVAL_SECONDS), flush=True)
    consecutive_errors = 0
    next_tick = time.monotonic()

    try:
        while not _stop.is_set():
            if sensor is None:
                sensor, bus = connect_sensor()
                if sensor is None:
                    break
                consecutive_errors = 0
                next_tick = time.monotonic()

            try:
                ready = sensor.get_sensor_data()
            except (RuntimeError, OSError) as error:
                consecutive_errors += 1
                print(
                    "BME680 read error (%d/%d): %s"
                    % (consecutive_errors, REINIT_AFTER_ERRORS, error),
                    flush=True,
                )
                if consecutive_errors >= REINIT_AFTER_ERRORS:
                    close_bus(bus)
                    sensor, bus = None, None
                _stop.wait(min(5.0, INTERVAL_SECONDS))
                next_tick = time.monotonic()
                continue

            consecutive_errors = 0
            if ready:
                row = [
                    datetime.now(timezone.utc).isoformat(),
                    round(sensor.data.temperature, 2),
                    round(sensor.data.humidity, 2),
                    round(sensor.data.pressure, 2),
                    round(sensor.data.gas_resistance) if sensor.data.heat_stable else "",
                ]
                try:
                    append_row(row)
                    print(row, flush=True)
                except OSError as error:
                    print("CSV write error: %s" % error, flush=True)

            next_tick += INTERVAL_SECONDS
            now = time.monotonic()
            if next_tick <= now:
                next_tick = now + INTERVAL_SECONDS
            _stop.wait(next_tick - now)
    finally:
        close_bus(bus)


if __name__ == "__main__":
    main()
