#!/usr/bin/env python3
"""Read a BME680 on I2C and append one CSV row on a fixed interval.

Station's server reads this same file plus data/sensor_status.json. The script
tries I2C address 0x76, then 0x77. Gas resistance stays blank until the heater
is stable.
"""

import csv
import io
import json
import os
import signal
import threading
import time
from datetime import datetime, timezone

import bme680
import smbus2

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get("BME_CSV", os.path.join(HERE, "data", "readings.csv"))
STATUS_PATH = os.environ.get(
    "BME_STATUS", os.path.join(os.path.dirname(CSV_PATH), "sensor_status.json")
)
I2C_BUS = int(os.environ.get("BME_I2C_BUS", "1"))
INTERVAL_SECONDS = max(1.0, float(os.environ.get("BME_INTERVAL", "60")))
REINIT_AFTER_ERRORS = 3

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]
_stop = threading.Event()
_status_state = {
    "model": "BME680",
    "state": "starting",
    "detected": False,
    "i2c_bus": I2C_BUS,
    "i2c_addr": None,
    "chip_id": None,
    "heat_stable": False,
    "consecutive_errors": 0,
    "error": None,
    "interval_s": INTERVAL_SECONDS,
    "last_sample_at": None,
    "updated_at": None,
    "pid": os.getpid(),
}


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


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


def write_status(**updates):
    _status_state.update(updates)
    _status_state["updated_at"] = _now_iso()
    _status_state["pid"] = os.getpid()
    try:
        os.makedirs(os.path.dirname(STATUS_PATH), exist_ok=True)
        tmp_path = STATUS_PATH + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(_status_state, handle)
        os.replace(tmp_path, STATUS_PATH)
    except OSError as error:
        print("status write error: %s" % error, flush=True)


def make_sensor():
    bus = smbus2.SMBus(I2C_BUS)
    try:
        addr = bme680.I2C_ADDR_PRIMARY
        try:
            sensor = bme680.BME680(bme680.I2C_ADDR_PRIMARY, i2c_device=bus)
        except (RuntimeError, OSError):
            addr = bme680.I2C_ADDR_SECONDARY
            sensor = bme680.BME680(bme680.I2C_ADDR_SECONDARY, i2c_device=bus)

        sensor.set_humidity_oversample(bme680.OS_2X)
        sensor.set_pressure_oversample(bme680.OS_4X)
        sensor.set_temperature_oversample(bme680.OS_8X)
        sensor.set_filter(bme680.FILTER_SIZE_3)
        sensor.set_gas_status(bme680.ENABLE_GAS_MEAS)
        sensor.set_gas_heater_temperature(320)
        sensor.set_gas_heater_duration(150)
        sensor.select_gas_heater_profile(0)
        chip_id = getattr(sensor, "chip_id", None)
        return sensor, bus, addr, chip_id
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
            sensor, bus, addr, chip_id = make_sensor()
            write_status(
                state="warming",
                detected=True,
                i2c_addr="0x%02x" % addr,
                chip_id=("0x%02x" % chip_id) if isinstance(chip_id, int) else None,
                heat_stable=False,
                consecutive_errors=0,
                error=None,
            )
            return sensor, bus
        except (RuntimeError, OSError) as error:
            print("BME680 not ready: %s" % error, flush=True)
            write_status(
                state="not_detected",
                detected=False,
                i2c_addr=None,
                chip_id=None,
                heat_stable=False,
                error=str(error),
            )
            _stop.wait(5.0)
    return None, None


def main():
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    ensure_csv_header()
    write_status(state="starting", detected=False, error=None)

    sensor, bus = connect_sensor()
    if sensor is None:
        return

    print(
        "logging %s @ %s to %s every %ss"
        % (_status_state["model"], _status_state["i2c_addr"], CSV_PATH, INTERVAL_SECONDS),
        flush=True,
    )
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
                    write_status(
                        state="not_detected",
                        detected=False,
                        i2c_addr=None,
                        chip_id=None,
                        heat_stable=False,
                        consecutive_errors=consecutive_errors,
                        error=str(error),
                    )
                else:
                    write_status(
                        state="error",
                        detected=True,
                        consecutive_errors=consecutive_errors,
                        error=str(error),
                    )
                _stop.wait(min(5.0, INTERVAL_SECONDS))
                next_tick = time.monotonic()
                continue

            consecutive_errors = 0
            if ready:
                now_iso = _now_iso()
                heat_stable = bool(sensor.data.heat_stable)
                row = [
                    now_iso,
                    round(sensor.data.temperature, 2),
                    round(sensor.data.humidity, 2),
                    round(sensor.data.pressure, 2),
                    round(sensor.data.gas_resistance) if heat_stable else "",
                ]
                try:
                    append_row(row)
                    print(row, flush=True)
                    write_status(
                        state="ok" if heat_stable else "warming",
                        detected=True,
                        heat_stable=heat_stable,
                        consecutive_errors=0,
                        error=None,
                        last_sample_at=now_iso,
                    )
                except OSError as error:
                    print("CSV write error: %s" % error, flush=True)
                    write_status(
                        state="error",
                        detected=True,
                        error="CSV write error: %s" % error,
                    )

            next_tick += INTERVAL_SECONDS
            now = time.monotonic()
            if next_tick <= now:
                next_tick = now + INTERVAL_SECONDS
            _stop.wait(next_tick - now)
    finally:
        write_status(state="stopped")
        close_bus(bus)


if __name__ == "__main__":
    main()
