#!/usr/bin/env python3
"""Station: camera, BME680 history, and host telemetry."""

import csv
import hashlib
import io
import json
import os
import re
import subprocess
import threading
import time
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, unquote, urlencode, urlparse
from urllib.request import Request, urlopen

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get(
    "BME_CSV", os.path.join(HERE, "data", "readings.csv")
)
STATUS_PATH = os.environ.get(
    "BME_STATUS", os.path.join(os.path.dirname(CSV_PATH), "sensor_status.json")
)
LOGGER_SERVICE = os.environ.get("LOGGER_SERVICE", "bme680-logger.service")
I2C_BUS = int(os.environ.get("BME_I2C_BUS", "1"))
WHEP_URL = os.environ.get("WHEP_URL", "http://127.0.0.1:8889/cam/whep")
RECORDINGS_DIR = os.environ.get("RECORDINGS_DIR", "/var/lib/mediamtx/recordings/cam")
PLAYBACK_URL = os.environ.get("PLAYBACK_URL", "http://127.0.0.1:9996")
RECORDINGS_PATH = os.environ.get("RECORDINGS_PATH", "cam")
MEDIAMTX_CONFIG = os.environ.get("MEDIAMTX_CONFIG", "/etc/mediamtx.yml")
HOST = os.environ.get("DASH_HOST", "0.0.0.0")
PORT = int(os.environ.get("DASH_PORT", "8090"))
MAX_POINTS = 800
LARGE_ROWS = 1500
DEFAULT_HOURS = 24
HOST_SAMPLE_INTERVAL = float(os.environ.get("HOST_SAMPLE_INTERVAL", "1.5"))
MAX_WHEP_BODY = 65536
KEEP_IFACES = ("wlan0", "eth0", "tailscale0")

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]
WHEP_SESSION_RE = re.compile(r"^[A-Za-z0-9._-]+$")
RECORDING_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+\.mp4$")
RECORDING_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})_(\d{2}-\d{2}-\d{2})-(\d+)$")
STREAM_CHUNK_BYTES = 65536
MAX_PLAYBACK_DURATION_S = 14400
PLAYBACK_CACHE_DIR = os.environ.get("PLAYBACK_CACHE_DIR", "/tmp/station-playback-cache")
PLAYBACK_CACHE_MAX_BYTES = int(os.environ.get("PLAYBACK_CACHE_MAX_BYTES", str(1024 * 1024 * 1024)))
PLAYBACK_CACHE_TTL_S = int(os.environ.get("PLAYBACK_CACHE_TTL_S", "600"))
PLAYBACK_CACHE_MAX_DURATION_S = int(os.environ.get("PLAYBACK_CACHE_MAX_DURATION_S", "3700"))
FAVICON = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'>"
    "<rect width='32' height='32' fill='#0e100e'/>"
    "<rect width='32' height='14' fill='#d7dbd4'/>"
    "<rect x='4' y='20' width='10' height='3' fill='#dff25a'/></svg>"
).encode()


def parse_ts(value):
    if not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        stamp = datetime.fromisoformat(text)
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return stamp.astimezone(timezone.utc)


def num(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def pack_with_ts(row):
    stamp = parse_ts(row.get("timestamp", ""))
    if stamp is None:
        return None
    return (
        stamp.timestamp(),
        {
            "t": stamp.isoformat(),
            "temperature_c": num(row.get("temperature_c")),
            "humidity_pct": num(row.get("humidity_pct")),
            "pressure_hpa": num(row.get("pressure_hpa")),
            "gas_ohms": num(row.get("gas_ohms")),
        },
    )


class CsvCache:
    """Thread-safe incremental cache for readings.csv."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.ino = None
        self.mtime_ns = None
        self.size = 0
        self.offset = 0
        self.header = list(HEADER)
        self.timestamps = []
        self.rows = []
        self.is_sorted = True

    def _reset(self):
        self.ino = None
        self.mtime_ns = None
        self.size = 0
        self.offset = 0
        self.header = list(HEADER)
        self.timestamps = []
        self.rows = []
        self.is_sorted = True

    def _ingest_text(self, text, from_start):
        reader = csv.reader(io.StringIO(text))
        first_row = from_start
        for cols in reader:
            if not cols:
                continue
            if first_row:
                first_row = False
                if cols[0].strip() == "timestamp":
                    self.header = [c.strip() for c in cols]
                    continue
            if cols[0].strip() == "timestamp":
                continue
            row_dict = {
                key: cols[idx] if idx < len(cols) else ""
                for idx, key in enumerate(self.header)
            }
            packed = pack_with_ts(row_dict)
            if packed is None:
                continue
            ts, item = packed
            if self.timestamps and ts < self.timestamps[-1]:
                self.is_sorted = False
            self.timestamps.append(ts)
            self.rows.append(item)

    def _sync_locked(self):
        try:
            st = os.stat(self.path)
        except OSError:
            self._reset()
            return

        if (
            self.ino == st.st_ino
            and self.mtime_ns == st.st_mtime_ns
            and self.size == st.st_size
        ):
            return

        from_start = (
            self.ino != st.st_ino
            or st.st_size < self.offset
            or self.offset == 0
        )
        if from_start:
            self._reset()
            self.ino = st.st_ino

        try:
            with open(self.path, "rb") as handle:
                handle.seek(self.offset)
                raw = handle.read()
        except OSError:
            self._reset()
            return

        last_nl = raw.rfind(b"\n")
        if last_nl == -1:
            if from_start and raw.strip():
                self._ingest_text(raw.decode(errors="replace"), True)
                self.offset += len(raw)
        else:
            complete = raw[: last_nl + 1]
            self._ingest_text(complete.decode(errors="replace"), from_start)
            self.offset += len(complete)

        self.ino = st.st_ino
        self.mtime_ns = st.st_mtime_ns
        self.size = st.st_size

    def stats(self):
        with self.lock:
            self._sync_locked()
            count = len(self.rows)
            if not count:
                return {
                    "rows": 0,
                    "bytes": self.size,
                    "first": None,
                    "last": None,
                    "recent_from": None,
                }
            recent_idx = max(0, count - LARGE_ROWS)
            return {
                "rows": count,
                "bytes": self.size,
                "first": self.rows[0]["t"],
                "last": self.rows[-1]["t"],
                "recent_from": self.rows[recent_idx]["t"],
            }

    def tail(self, count):
        if count < 1:
            return []
        with self.lock:
            self._sync_locked()
            if not self.rows:
                return []
            return list(self.rows[-count:])

    def between(self, start, end):
        start_ts = start.timestamp() if start is not None else None
        end_ts = end.timestamp() if end is not None else None
        with self.lock:
            self._sync_locked()
            if not self.rows:
                return []
            if self.is_sorted:
                lo = bisect_left(self.timestamps, start_ts) if start_ts is not None else 0
                hi = bisect_right(self.timestamps, end_ts) if end_ts is not None else len(self.rows)
                return list(self.rows[lo:hi])
            matched = []
            for ts, item in zip(self.timestamps, self.rows):
                if start_ts is not None and ts < start_ts:
                    continue
                if end_ts is not None and ts > end_ts:
                    continue
                matched.append(item)
            return matched


_csv_cache = CsvCache(CSV_PATH)


def tail_packed(count):
    return _csv_cache.tail(count)


def file_stats():
    return _csv_cache.stats()


def readings_between(start, end):
    return _csv_cache.between(start, end)


def downsample(rows, limit):
    if len(rows) <= limit:
        return rows
    if limit < 2:
        return rows[:limit]
    step = (len(rows) - 1) / (limit - 1)
    chosen = []
    seen = set()
    for index in range(limit):
        pos = round(index * step)
        if pos not in seen:
            seen.add(pos)
            chosen.append(rows[pos])
    return chosen


def rows_to_csv(rows):
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(HEADER)
    for item in rows:
        writer.writerow([
            item["t"],
            "" if item["temperature_c"] is None else item["temperature_c"],
            "" if item["humidity_pct"] is None else item["humidity_pct"],
            "" if item["pressure_hpa"] is None else item["pressure_hpa"],
            "" if item["gas_ohms"] is None else item["gas_ohms"],
        ])
    return buf.getvalue().encode("utf-8")


def read_proc_cpus():
    agg = None
    cores = []
    with open("/proc/stat") as handle:
        for line in handle:
            if not line.startswith("cpu"):
                break
            parts = [int(part) for part in line.split()[1:]]
            idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
            total = sum(parts)
            if line.startswith("cpu "):
                agg = (idle, total)
            else:
                cores.append((idle, total))
    return agg, cores


def read_net():
    totals = {}
    with open("/proc/net/dev") as handle:
        lines = handle.readlines()[2:]
    for line in lines:
        if ":" not in line:
            continue
        name, data = line.split(":", 1)
        cols = data.split()
        if len(cols) < 9:
            continue
        totals[name.strip()] = (int(cols[0]), int(cols[8]))
    return totals


def delta_pct(prev, cur):
    if not prev or not cur:
        return None
    delta_total = cur[1] - prev[1]
    if delta_total <= 0:
        return None
    delta_idle = cur[0] - prev[0]
    value = 100.0 * (delta_total - delta_idle) / delta_total
    if value < 0:
        value = 0.0
    if value > 100:
        value = 100.0
    return round(value, 1)


def read_mem():
    info = {}
    with open("/proc/meminfo") as handle:
        for line in handle:
            key, _, rest = line.partition(":")
            parts = rest.split()
            if parts:
                info[key] = int(parts[0]) * 1024
    total = info.get("MemTotal", 0)
    avail = info.get("MemAvailable", info.get("MemFree", 0))
    return total, max(0, total - avail)


def read_disk():
    stats = os.statvfs("/")
    total = stats.f_frsize * stats.f_blocks
    free = stats.f_frsize * stats.f_bfree
    avail = stats.f_frsize * stats.f_bavail
    used = total - free
    denom = used + avail
    pct = round(100.0 * used / denom, 1) if denom else 0.0
    return total, used, pct


def read_temp():
    try:
        with open("/sys/class/thermal/thermal_zone0/temp") as handle:
            return round(int(handle.read().strip()) / 1000.0, 1)
    except (OSError, ValueError):
        return None


def read_mhz():
    try:
        with open("/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq") as handle:
            return int(int(handle.read().strip()) / 1000)
    except (OSError, ValueError):
        return None


def read_model():
    try:
        with open("/proc/device-tree/model", "rb") as handle:
            return handle.read().decode(errors="replace").strip("\x00").strip()
    except OSError:
        return ""


def iface_up(name):
    try:
        with open("/sys/class/net/%s/operstate" % name) as handle:
            return handle.read().strip() != "down"
    except OSError:
        return False


def take_sample():
    return time.monotonic(), read_proc_cpus(), read_net()


def build_host_snapshot(prev_sample, cur_sample):
    now, cpu, nets = cur_sample
    prev_now, prev_cpu, prev_nets = prev_sample
    dt = now - prev_now
    cpu_pct = None
    core_pcts = []
    rates = {}
    if dt >= 0.05:
        cpu_pct = delta_pct(prev_cpu[0], cpu[0])
        core_pcts = [delta_pct(prev, cur) for prev, cur in zip(prev_cpu[1], cpu[1])]
        for name in KEEP_IFACES:
            if name not in nets or name not in prev_nets or not iface_up(name):
                continue
            rx, tx = nets[name]
            prev_rx, prev_tx = prev_nets[name]
            rates[name] = {
                "rx_bps": int(round(max(0, (rx - prev_rx) / dt))),
                "tx_bps": int(round(max(0, (tx - prev_tx) / dt))),
            }
    mem_total, mem_used = read_mem()
    disk_total, disk_used, disk_pct = read_disk()
    with open("/proc/loadavg") as handle:
        load_parts = handle.read().split()
    with open("/proc/uptime") as handle:
        uptime_s = int(float(handle.read().split()[0]))
    return {
        "hostname": os.uname().nodename,
        "model": read_model(),
        "cores": os.cpu_count() or len(core_pcts),
        "uptime_s": uptime_s,
        "load": [round(float(part), 2) for part in load_parts[:3]],
        "cpu_pct": cpu_pct,
        "cpu_mhz": read_mhz(),
        "cores_pct": core_pcts,
        "mem_total": mem_total,
        "mem_used": mem_used,
        "disk_total": disk_total,
        "disk_used": disk_used,
        "disk_pct": disk_pct,
        "temp_c": read_temp(),
        "net": rates,
        "time": datetime.now(timezone.utc).isoformat(),
    }


class HostSampler:
    """Single background sampler so multiple clients share consistent CPU/net rates."""

    def __init__(self, interval=HOST_SAMPLE_INTERVAL):
        self.interval = max(0.5, interval)
        self.lock = threading.Lock()
        self.snapshot = None
        self.error = None
        self._started = False
        self._ready = threading.Event()

    def start(self):
        with self.lock:
            if self._started:
                return
            self._started = True
        thread = threading.Thread(target=self._run, name="host-sampler", daemon=True)
        thread.start()

    def _run(self):
        prev = None
        while True:
            try:
                if prev is None:
                    prev = take_sample()
                    time.sleep(0.2)
                cur = take_sample()
                snap = build_host_snapshot(prev, cur)
                prev = cur
                with self.lock:
                    self.snapshot = snap
                    self.error = None
                self._ready.set()
            except (OSError, ValueError) as error:
                with self.lock:
                    self.error = str(error)
                self._ready.set()
            time.sleep(self.interval)

    def get(self):
        self.start()
        self._ready.wait(timeout=2.0)
        with self.lock:
            if self.snapshot is not None:
                return self.snapshot
            if self.error is not None:
                raise OSError(self.error)
        prev = take_sample()
        time.sleep(0.2)
        return build_host_snapshot(prev, take_sample())


_host_sampler = HostSampler()


def host_payload():
    return _host_sampler.get()


_sensor_restart_lock = threading.Lock()
_last_sensor_restart = 0.0


def read_service_info():
    info = {
        "unit": LOGGER_SERVICE,
        "active": "unknown",
        "sub": "unknown",
        "pid": None,
        "restarts": 0,
        "since": None,
    }
    try:
        proc = subprocess.run(
            [
                "systemctl",
                "show",
                LOGGER_SERVICE,
                "--no-pager",
                "-p",
                "ActiveState,SubState,MainPID,ActiveEnterTimestamp,NRestarts",
            ],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return info
    if proc.returncode != 0:
        return info
    for line in proc.stdout.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if key == "ActiveState":
            info["active"] = value or "unknown"
        elif key == "SubState":
            info["sub"] = value or "unknown"
        elif key == "MainPID":
            try:
                pid = int(value)
                info["pid"] = pid if pid > 0 else None
            except ValueError:
                pass
        elif key == "NRestarts":
            try:
                info["restarts"] = int(value)
            except ValueError:
                pass
        elif key == "ActiveEnterTimestamp" and value:
            info["since"] = value
    return info


def read_status_file():
    try:
        with open(STATUS_PATH, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def sensor_status_payload():
    service = read_service_info()
    file_status = read_status_file()
    i2c_present = os.path.exists("/dev/i2c-%d" % I2C_BUS)
    tail = tail_packed(1)
    latest_row = tail[-1] if tail else None
    latest_t = latest_row["t"] if latest_row else None
    sample_age_s = None
    if latest_t:
        stamp = parse_ts(latest_t)
        if stamp is not None:
            sample_age_s = max(0, int(round((datetime.now(timezone.utc) - stamp).total_seconds())))

    model = (file_status or {}).get("model") or "BME680"
    interval_s = (file_status or {}).get("interval_s") or 60
    detected = None
    i2c_addr = None
    chip_id = None
    heat_stable = False
    consecutive_errors = 0
    error = None
    updated_at = (file_status or {}).get("updated_at")

    svc_active = service["active"]
    if svc_active in ("activating", "reloading"):
        state = "restarting"
    elif svc_active not in ("active", "unknown"):
        state = "service_down"
        error = (file_status or {}).get("error")
    elif file_status is not None and (
        service["pid"] is None
        or file_status.get("pid") in (None, service["pid"])
    ):
        state = file_status.get("state") or "unknown"
        detected = file_status.get("detected")
        i2c_addr = file_status.get("i2c_addr")
        chip_id = file_status.get("chip_id")
        heat_stable = bool(file_status.get("heat_stable"))
        consecutive_errors = int(file_status.get("consecutive_errors") or 0)
        error = file_status.get("error")
    else:
        state = "starting"

    if not i2c_present and detected is not True:
        state = "not_detected"
        detected = False
        if not error:
            error = "/dev/i2c-%d not found" % I2C_BUS

    if state == "service_down":
        summary = "Logger service %s (%s)" % (service["active"], service["sub"])
    elif state == "restarting":
        summary = "Restarting logger service…"
    elif state == "starting":
        summary = "Probing I2C-%d for %s…" % (I2C_BUS, model)
    elif detected is False or state == "not_detected":
        summary = "%s not detected on I2C-%d" % (model, I2C_BUS)
    elif state == "error":
        summary = "%s read error (%d)" % (model, consecutive_errors)
    elif detected is True:
        addr_part = " @ %s" % i2c_addr if i2c_addr else ""
        heat_part = "Heater stable" if heat_stable else "Heater warming"
        summary = "%s%s · %s" % (model, addr_part, heat_part)
    else:
        summary = "%s status unavailable" % model

    return {
        "model": model,
        "state": state,
        "detected": detected,
        "i2c_bus": I2C_BUS,
        "i2c_bus_present": i2c_present,
        "i2c_addr": i2c_addr,
        "chip_id": chip_id,
        "heat_stable": heat_stable,
        "consecutive_errors": consecutive_errors,
        "error": error,
        "interval_s": interval_s,
        "last_sample_at": latest_t or (file_status or {}).get("last_sample_at"),
        "sample_age_s": sample_age_s,
        "updated_at": updated_at,
        "summary": summary,
        "service": service,
    }


def restart_sensor_service():
    global _last_sensor_restart
    with _sensor_restart_lock:
        now = time.monotonic()
        if now - _last_sensor_restart < 2.5:
            return 429, {
                "ok": False,
                "error": "Restart already in progress, wait a moment",
                "sensor": sensor_status_payload(),
            }
        _last_sensor_restart = now
        prev_pid = read_service_info().get("pid")
        cmd = (
            ["systemctl", "restart", LOGGER_SERVICE]
            if os.geteuid() == 0
            else ["sudo", "-n", "systemctl", "restart", LOGGER_SERVICE]
        )
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as error:
            return 500, {
                "ok": False,
                "error": str(error),
                "sensor": sensor_status_payload(),
            }
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "systemctl restart failed").strip()
            return 500, {
                "ok": False,
                "error": err,
                "sensor": sensor_status_payload(),
            }

        deadline = time.monotonic() + 2.5
        status = sensor_status_payload()
        while time.monotonic() < deadline:
            svc_pid = status["service"].get("pid")
            if svc_pid and svc_pid != prev_pid and status["state"] not in ("starting", "restarting"):
                break
            time.sleep(0.2)
            status = sensor_status_payload()
        return 200, {"ok": True, "sensor": status}


def parse_range_query(query):
    """Validate and resolve ?from=...&to=... query parameters.

    Returns (start, end, error_message).
    """
    raw_from = query.get("from", [""])[0].strip()
    raw_to = query.get("to", [""])[0].strip()
    start = parse_ts(raw_from) if raw_from else None
    end = parse_ts(raw_to) if raw_to else None

    if raw_from and start is None:
        return None, None, "Invalid 'from' timestamp"
    if raw_to and end is None:
        return None, None, "Invalid 'to' timestamp"
    if start is not None and end is not None and start > end:
        return None, None, "'from' must be earlier than 'to'"

    if start is None or end is None:
        stats = file_stats()
        last = parse_ts(stats["last"]) if stats["last"] else datetime.now(timezone.utc)
        if end is None:
            end = last
        if start is None:
            start = end - timedelta(hours=DEFAULT_HOURS)
        if start > end:
            return None, None, "'from' must be earlier than 'to'"

    return start, end, None


def rewrite_whep_location(location):
    if not location:
        return None
    loc_path = urlparse(location).path.rstrip("/")
    upstream_prefix = urlparse(WHEP_URL).path.rstrip("/") + "/"
    if loc_path.startswith(upstream_prefix):
        session_id = loc_path[len(upstream_prefix):]
    else:
        session_id = loc_path.rsplit("/", 1)[-1]
    if session_id and WHEP_SESSION_RE.match(session_id):
        return "/api/whep/" + session_id
    return None


def whep_target_url(req_path):
    if req_path == "/api/whep":
        return WHEP_URL
    prefix = "/api/whep/"
    if req_path.startswith(prefix):
        session_id = req_path[len(prefix):]
        if session_id and WHEP_SESSION_RE.match(session_id):
            return WHEP_URL.rstrip("/") + "/" + session_id
    return None



def read_recording_config():
    retention = os.environ.get("RECORDINGS_RETENTION", "").strip() or None
    segment_duration = None
    try:
        with open(MEDIAMTX_CONFIG, "r", encoding="utf-8") as handle:
            for line in handle:
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if retention is None and stripped.startswith("recordDeleteAfter:"):
                    val = stripped.split(":", 1)[1].strip().strip('"' "'")
                    if val:
                        retention = val
                elif segment_duration is None and stripped.startswith("recordSegmentDuration:"):
                    val = stripped.split(":", 1)[1].strip().strip('"' "'")
                    if val:
                        segment_duration = val
    except OSError:
        pass
    return {
        "retention": retention,
        "segment_duration": segment_duration,
        "path": RECORDINGS_PATH,
    }


def parse_recording_filename_ts(name):
    stem = name[:-4] if name.endswith(".mp4") else name
    match = RECORDING_TS_RE.match(stem)
    if not match:
        return None
    date_part, time_part, frac_part = match.groups()
    micro = int(frac_part[:6].ljust(6, "0"))
    local_tz = datetime.now().astimezone().tzinfo
    try:
        dt = datetime.strptime(
            f"{date_part} {time_part}", "%Y-%m-%d %H-%M-%S"
        ).replace(microsecond=micro, tzinfo=local_tz)
    except ValueError:
        return None
    return dt


def list_playback_spans():
    url = PLAYBACK_URL.rstrip("/") + "/list?" + urlencode({"path": RECORDINGS_PATH})
    try:
        with urlopen(Request(url, method="GET"), timeout=5) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except HTTPError as error:
        if error.code == 404:
            return [], True, None
        return [], False, f"Playback server HTTP {error.code}"
    except (URLError, OSError, ValueError) as error:
        return [], False, str(getattr(error, "reason", error))

    spans = []
    if isinstance(raw, list):
        for item in raw:
            start_raw = item.get("start")
            dur = num(item.get("duration"))
            start_dt = parse_ts(start_raw) if start_raw else None
            if start_dt is None or dur is None or dur <= 0:
                continue
            end_dt = start_dt + timedelta(seconds=dur)
            spans.append(
                {
                    "start": start_dt.isoformat(),
                    "end": end_dt.isoformat(),
                    "duration_s": round(dur, 3),
                }
            )
    spans.sort(key=lambda s: s["start"])
    return spans, True, None


def list_recording_segments():
    segments = []
    total_bytes = 0
    now_ts = time.time()
    try:
        entries = list(os.scandir(RECORDINGS_DIR))
    except OSError:
        entries = []

    for entry in entries:
        if not entry.is_file() or not RECORDING_NAME_RE.match(entry.name):
            continue
        try:
            st = entry.stat()
        except OSError:
            continue
        total_bytes += st.st_size
        start_dt = parse_recording_filename_ts(entry.name)
        mtime_dt = datetime.fromtimestamp(st.st_mtime, tz=timezone.utc)
        if start_dt is not None:
            start_utc = start_dt.astimezone(timezone.utc)
            duration_s = max(0.0, st.st_mtime - start_utc.timestamp())
            start_iso = start_utc.isoformat()
        else:
            start_iso = mtime_dt.isoformat()
            duration_s = None
        is_active = (now_ts - st.st_mtime) < 15.0
        segments.append(
            {
                "name": entry.name,
                "start": start_iso,
                "end": mtime_dt.isoformat(),
                "mtime": mtime_dt.isoformat(),
                "size_bytes": st.st_size,
                "duration_s": round(duration_s, 1) if duration_s is not None else None,
                "is_active": is_active,
            }
        )

    segments.sort(key=lambda s: s["start"], reverse=True)

    disk = None
    stat_target = RECORDINGS_DIR if os.path.isdir(RECORDINGS_DIR) else "/"
    try:
        vfs = os.statvfs(stat_target)
        disk_total = vfs.f_frsize * vfs.f_blocks
        disk_free = vfs.f_frsize * vfs.f_bavail
        disk_used = max(0, disk_total - (vfs.f_frsize * vfs.f_bfree))
        disk = {
            "total_bytes": disk_total,
            "used_bytes": disk_used,
            "free_bytes": disk_free,
            "used_pct": round((disk_used / disk_total) * 100.0, 1) if disk_total else 0.0,
        }
    except OSError:
        pass

    return segments, total_bytes, disk


def recordings_payload():
    spans, playback_ok, playback_err = list_playback_spans()
    segments, total_bytes, disk = list_recording_segments()
    total_duration_s = sum(s["duration_s"] for s in spans) if spans else sum(
        s["duration_s"] or 0.0 for s in segments
    )
    oldest = spans[0]["start"] if spans else (segments[-1]["start"] if segments else None)
    newest = spans[-1]["end"] if spans else (segments[0]["end"] if segments else None)
    return {
        "now": datetime.now(timezone.utc).isoformat(),
        "playback_available": playback_ok,
        "playback_error": playback_err,
        "config": read_recording_config(),
        "storage": {
            "recordings_bytes": total_bytes,
            "segment_count": len(segments),
            "total_duration_s": round(total_duration_s, 1),
            "oldest": oldest,
            "newest": newest,
            "disk": disk,
        },
        "spans": spans,
        "segments": segments,
    }


def resolve_recording_file(name):
    if not name or not RECORDING_NAME_RE.match(name):
        return None
    base = os.path.realpath(RECORDINGS_DIR)
    candidate = os.path.realpath(os.path.join(base, name))
    if os.path.dirname(candidate) != base or not os.path.isfile(candidate):
        return None
    return candidate


def parse_byte_range(header_value, total_size):
    if not header_value:
        return None
    text = header_value.strip()
    if not text.lower().startswith("bytes="):
        return "invalid"
    spec = text[6:].split(",", 1)[0].strip()
    if "-" not in spec:
        return "invalid"
    raw_start, raw_end = spec.split("-", 1)
    try:
        if raw_start == "":
            suffix = int(raw_end)
            if suffix <= 0:
                return "invalid"
            start = max(0, total_size - suffix)
            end = total_size - 1
        else:
            start = int(raw_start)
            end = int(raw_end) if raw_end != "" else total_size - 1
    except ValueError:
        return "invalid"
    if start < 0 or start >= total_size or end < start:
        return "invalid"
    end = min(end, total_size - 1)
    return (start, end)


class PlaybackClipCache:
    """Bounded tmpfs-backed MP4 clip cache enabling HTTP 206 byte-range seeking
    for Safari/WebKit, iOS, Chrome, and Firefox playback."""

    def __init__(self, cache_dir, max_bytes, ttl_s):
        self.cache_dir = cache_dir
        self.max_bytes = max_bytes
        self.ttl_s = ttl_s
        self._meta_lock = threading.Lock()
        self._key_locks = {}
        self._access = {}

    def init_clean(self):
        try:
            os.makedirs(self.cache_dir, exist_ok=True)
            for entry in os.scandir(self.cache_dir):
                if entry.is_file():
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        pass
        except OSError:
            pass

    def _get_key_lock(self, key):
        with self._meta_lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    def _clip_path(self, key):
        return os.path.join(self.cache_dir, key + ".mp4")

    def _prune_locked(self, keep_key=None):
        now = time.time()
        entries = []
        total = 0
        try:
            for entry in os.scandir(self.cache_dir):
                if not entry.is_file() or not entry.name.endswith(".mp4"):
                    continue
                key = entry.name[:-4]
                try:
                    st = entry.stat()
                except OSError:
                    continue
                last_used = self._access.get(key, st.st_mtime)
                if key != keep_key and (now - last_used) > self.ttl_s:
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        pass
                    self._access.pop(key, None)
                    continue
                total += st.st_size
                entries.append((last_used, key, entry.path, st.st_size))
        except OSError:
            return

        if total <= self.max_bytes:
            return
        entries.sort(key=lambda item: item[0])
        for _, key, fpath, size in entries:
            if total <= self.max_bytes:
                break
            if key == keep_key:
                continue
            try:
                os.unlink(fpath)
                total -= size
            except OSError:
                pass
            self._access.pop(key, None)

    def get_or_fetch(self, start_iso, duration_s, fmt):
        os.makedirs(self.cache_dir, exist_ok=True)
        raw_key = f"{RECORDINGS_PATH}|{start_iso}|{duration_s:.3f}|{fmt}"
        key = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:24]
        final_path = self._clip_path(key)

        lock = self._get_key_lock(key)
        with lock:
            if os.path.isfile(final_path):
                try:
                    if os.path.getsize(final_path) > 0:
                        with self._meta_lock:
                            self._access[key] = time.time()
                        return final_path, None, None
                except OSError:
                    pass

            params = {
                "path": RECORDINGS_PATH,
                "start": start_iso,
                "duration": f"{duration_s:.3f}",
                "format": fmt,
            }
            target_url = PLAYBACK_URL.rstrip("/") + "/get?" + urlencode(params)
            tmp_path = os.path.join(
                self.cache_dir, f".{key}.{threading.get_ident()}.tmp"
            )
            try:
                with urlopen(Request(target_url, method="GET"), timeout=60) as upstream:
                    total_written = 0
                    with open(tmp_path, "wb") as out:
                        while True:
                            chunk = upstream.read(STREAM_CHUNK_BYTES)
                            if not chunk:
                                break
                            out.write(chunk)
                            total_written += len(chunk)
                if total_written <= 0:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                    return None, 404, "No footage available for requested range"
                os.replace(tmp_path, final_path)
            except HTTPError as error:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                detail = error.read().decode("utf-8", errors="replace").strip()
                return None, error.code, detail or f"Playback HTTP {error.code}"
            except (URLError, OSError) as error:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                return None, 502, str(getattr(error, "reason", error))

            with self._meta_lock:
                self._access[key] = time.time()
                self._prune_locked(keep_key=key)
            return final_path, None, None


_playback_cache = PlaybackClipCache(
    PLAYBACK_CACHE_DIR, PLAYBACK_CACHE_MAX_BYTES, PLAYBACK_CACHE_TTL_S
)

class StationHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    server_version = "station/2.1"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        print("%s - %s" % (self.address_string(), fmt % args), flush=True)

    def send_json(self, payload, status=200):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_file(self, path, content_type):
        try:
            with open(path, "rb") as handle:
                body = handle.read()
        except OSError:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_bounded_body(self, max_bytes):
        raw_len = self.headers.get("Content-Length", "0").strip()
        try:
            length = int(raw_len)
        except ValueError:
            self.send_json({"error": "Invalid Content-Length"}, status=400)
            return None
        if length < 0:
            self.send_json({"error": "Invalid Content-Length"}, status=400)
            return None
        if length > max_bytes:
            self.send_json({"error": "Payload too large"}, status=413)
            return None
        return self.rfile.read(length) if length else b""

    def _proxy_whep(self, method, target_url, body=None):
        headers = {}
        content_type = self.headers.get("Content-Type")
        if content_type:
            headers["Content-Type"] = content_type
        elif method == "POST":
            headers["Content-Type"] = "application/sdp"
        request = Request(target_url, data=body, method=method, headers=headers)
        try:
            with urlopen(request, timeout=15) as response:
                payload = response.read()
                status = response.status
                location = rewrite_whep_location(response.headers.get("Location"))
                resp_type = response.headers.get("Content-Type", "application/sdp")
        except HTTPError as error:
            if method == "DELETE" and error.code == 404:
                self.send_response(204)
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            payload = error.read()
            status = error.code
            location = rewrite_whep_location(error.headers.get("Location"))
            resp_type = error.headers.get("Content-Type", "text/plain")
        except URLError as error:
            self.send_json({"error": str(error.reason)}, status=502)
            return
        self.send_response(status)
        if payload:
            self.send_header("Content-Type", resp_type)
        self.send_header("Cache-Control", "no-store")
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)


    def _serve_local_mp4(self, file_path, download_name=None, head_only=False):
        try:
            total_size = os.path.getsize(file_path)
        except OSError:
            self.send_error(404)
            return

        range_header = self.headers.get("Range")
        byte_range = parse_byte_range(range_header, total_size) if range_header else None
        if byte_range == "invalid":
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{total_size}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if byte_range is not None:
            start, end = byte_range
            length = end - start + 1
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{total_size}")
        else:
            start, end = 0, total_size - 1
            length = total_size
            self.send_response(200)

        self.send_header("Content-Type", "video/mp4")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(length))
        if download_name:
            self.send_header("Content-Disposition", f'attachment; filename="{download_name}"')
        self.end_headers()
        if head_only or length == 0:
            return

        try:
            with open(file_path, "rb") as handle:
                handle.seek(start)
                remaining = length
                while remaining > 0:
                    chunk = handle.read(min(STREAM_CHUNK_BYTES, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
            self.close_connection = True

    def _serve_recording_file(self, name, download=False, head_only=False):
        file_path = resolve_recording_file(name)
        if not file_path:
            self.send_error(404)
            return
        self._serve_local_mp4(
            file_path,
            download_name=name if download else None,
            head_only=head_only,
        )

    def _proxy_playback(self, query, head_only=False):
        raw_start = query.get("start", [""])[0].strip().replace(" ", "+")
        raw_duration = query.get("duration", [""])[0].strip()
        fmt = query.get("format", ["mp4"])[0].strip().lower()
        download = query.get("download", [""])[0].strip() in ("1", "true", "yes")

        start_dt = parse_ts(raw_start)
        if start_dt is None:
            self.send_json({"error": "Invalid or missing start timestamp"}, status=400)
            return
        try:
            duration_s = float(raw_duration)
        except ValueError:
            self.send_json({"error": "Invalid or missing duration"}, status=400)
            return
        if duration_s <= 0 or duration_s > MAX_PLAYBACK_DURATION_S:
            self.send_json(
                {"error": f"Duration must be between 1 and {MAX_PLAYBACK_DURATION_S} seconds"},
                status=400,
            )
            return
        if fmt not in ("mp4", "fmp4"):
            self.send_json({"error": "Format must be mp4 or fmp4"}, status=400)
            return

        start_iso = start_dt.isoformat()
        stamp = start_dt.astimezone().strftime("%Y-%m-%d_%H-%M-%S")
        dl_name = f"{RECORDINGS_PATH}_{stamp}_{int(round(duration_s))}s.mp4" if download else None

        # Use tmpfs-backed clip cache for browser playback so Safari/WebKit, iOS,
        # Chrome, and Firefox get full HTTP 206 byte-range seeking and Content-Length.
        if duration_s <= PLAYBACK_CACHE_MAX_DURATION_S and (not download or not head_only):
            cached_path, err_status, err_msg = _playback_cache.get_or_fetch(
                start_iso, duration_s, fmt
            )
            if err_status is not None:
                self.send_json({"error": err_msg}, status=err_status)
                return
            self._serve_local_mp4(cached_path, download_name=dl_name, head_only=head_only)
            return

        if head_only:
            self.send_response(200)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        # Direct streaming fallback for very long downloads (> 1h)
        params = {
            "path": RECORDINGS_PATH,
            "start": start_iso,
            "duration": f"{duration_s:.3f}",
            "format": fmt,
        }
        target_url = PLAYBACK_URL.rstrip("/") + "/get?" + urlencode(params)
        try:
            upstream = urlopen(Request(target_url, method="GET"), timeout=60)
        except HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace").strip()
            self.send_json({"error": detail or f"Playback HTTP {error.code}"}, status=error.code)
            return
        except (URLError, OSError) as error:
            self.send_json({"error": str(getattr(error, "reason", error))}, status=502)
            return

        try:
            self.close_connection = True
            self.send_response(200)
            self.send_header("Content-Type", upstream.headers.get("Content-Type", "video/mp4"))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            if dl_name:
                self.send_header("Content-Disposition", f'attachment; filename="{dl_name}"')
            self.end_headers()
            while True:
                chunk = upstream.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
            pass
        finally:
            try:
                upstream.close()
            except OSError:
                pass

    def do_HEAD(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/api/recordings/playback":
            self._proxy_playback(parse_qs(parsed.query), head_only=True)
            return
        prefix = "/api/recordings/file/"
        if path.startswith(prefix):
            name = unquote(path[len(prefix):])
            query = parse_qs(parsed.query)
            download = query.get("download", [""])[0].strip() in ("1", "true", "yes")
            self._serve_recording_file(name, download=download, head_only=True)
            return
        self.send_error(404)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self.send_file(os.path.join(HERE, "index.html"), "text/html; charset=utf-8")
            return
        if path in ("/recordings", "/recordings.html"):
            self.send_file(os.path.join(HERE, "recordings.html"), "text/html; charset=utf-8")
            return
        if path == "/api/recordings":
            self.send_json(recordings_payload())
            return
        if path == "/api/recordings/playback":
            self._proxy_playback(parse_qs(parsed.query))
            return
        if path.startswith("/api/recordings/file/"):
            name = unquote(path[len("/api/recordings/file/"):])
            query = parse_qs(parsed.query)
            download = query.get("download", [""])[0].strip() in ("1", "true", "yes")
            self._serve_recording_file(name, download=download)
            return
        if path in ("/favicon.ico", "/favicon.svg"):
            self.send_response(200)
            self.send_header("Content-Type", "image/svg+xml")
            self.send_header("Cache-Control", "public, max-age=86400")
            self.send_header("Content-Length", str(len(FAVICON)))
            self.end_headers()
            self.wfile.write(FAVICON)
            return
        if path == "/api/latest":
            tail = tail_packed(2)
            self.send_json({
                "latest": tail[-1] if tail else None,
                "previous": tail[-2] if len(tail) > 1 else None,
                "sensor": sensor_status_payload(),
            })
            return
        if path == "/api/sensor":
            self.send_json(sensor_status_payload())
            return
        if path == "/api/host":
            try:
                self.send_json(host_payload())
            except (OSError, ValueError) as error:
                self.send_json({"error": str(error)}, status=500)
            return
        if path == "/api/meta":
            stats = file_stats()
            stats["large"] = stats["rows"] > LARGE_ROWS
            if stats["large"] and stats.get("recent_from"):
                stats["default_from"] = stats["recent_from"]
            else:
                last = parse_ts(stats["last"]) if stats["last"] else None
                stats["default_from"] = (
                    (last - timedelta(hours=DEFAULT_HOURS)).isoformat() if last else None
                )
            stats["default_to"] = stats["last"]
            stats.pop("recent_from", None)
            tail = tail_packed(2)
            stats["latest"] = tail[-1] if tail else None
            stats["previous"] = tail[-2] if len(tail) > 1 else None
            stats["sensor"] = sensor_status_payload()
            self.send_json(stats)
            return
        if path == "/api/readings":
            query = parse_qs(parsed.query)
            start, end, error = parse_range_query(query)
            if error:
                self.send_json({"error": error}, status=400)
                return
            rows = readings_between(start, end)
            shown = downsample(rows, MAX_POINTS)
            self.send_json(
                {
                    "from": start.isoformat() if start else None,
                    "to": end.isoformat() if end else None,
                    "matched": len(rows),
                    "shown": len(shown),
                    "downsampled": len(shown) < len(rows),
                    "readings": shown,
                }
            )
            return
        if path == "/api/readings.csv":
            query = parse_qs(parsed.query)
            raw_from = query.get("from", [""])[0].strip()
            raw_to = query.get("to", [""])[0].strip()
            if not raw_from and not raw_to:
                rows = readings_between(None, None)
            else:
                start, end, error = parse_range_query(query)
                if error:
                    self.send_json({"error": error}, status=400)
                    return
                rows = readings_between(start, end)
            body = rows_to_csv(rows)
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="station-readings.csv"')
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(404)

    def do_POST(self):
        req_path = urlparse(self.path).path
        if req_path == "/api/sensor/restart":
            status_code, payload = restart_sensor_service()
            self.send_json(payload, status=status_code)
            return
        target = whep_target_url(req_path)
        if target != WHEP_URL:
            self.send_error(404)
            return
        body = self._read_bounded_body(MAX_WHEP_BODY)
        if body is None:
            return
        self._proxy_whep("POST", target, body=body)

    def do_PATCH(self):
        target = whep_target_url(urlparse(self.path).path)
        if not target or target == WHEP_URL:
            self.send_error(404)
            return
        body = self._read_bounded_body(MAX_WHEP_BODY)
        if body is None:
            return
        self._proxy_whep("PATCH", target, body=body)

    def do_DELETE(self):
        target = whep_target_url(urlparse(self.path).path)
        if not target or target == WHEP_URL:
            self.send_error(404)
            return
        self._proxy_whep("DELETE", target)


def main():
    os.chdir(HERE)
    _playback_cache.init_clean()
    _host_sampler.start()
    server = StationHTTPServer((HOST, PORT), Handler)
    print("station on %s:%s" % (HOST, PORT), flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
