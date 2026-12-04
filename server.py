#!/usr/bin/env python3
"""Station: camera, BME680 history, and host telemetry."""

import csv
import io
import json
import os
import re
import threading
import time
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get(
    "BME_CSV", os.path.join(HERE, "data", "readings.csv")
)
WHEP_URL = os.environ.get("WHEP_URL", "http://127.0.0.1:8889/cam/whep")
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


class StationHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    server_version = "station/2.1"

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

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self.send_file(os.path.join(HERE, "index.html"), "text/html; charset=utf-8")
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
            })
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
        target = whep_target_url(urlparse(self.path).path)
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
    _host_sampler.start()
    server = StationHTTPServer((HOST, PORT), Handler)
    print("station on %s:%s" % (HOST, PORT), flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
