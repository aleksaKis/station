#!/usr/bin/env python3
"""Lab dashboard: camera, BME680 history, and host telemetry."""

import csv
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

HERE = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.environ.get(
    "BME_CSV", "/home/kissai/bme680-logger/data/readings.csv"
)
WHEP_URL = os.environ.get("WHEP_URL", "http://127.0.0.1:8889/cam/whep")
HOST = os.environ.get("DASH_HOST", "0.0.0.0")
PORT = int(os.environ.get("DASH_PORT", "8090"))
MAX_POINTS = 800
LARGE_ROWS = 1500
DEFAULT_HOURS = 24
KEEP_IFACES = ("wlan0", "eth0", "tailscale0")

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]
FAVICON = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'>"
    "<rect width='32' height='32' fill='#07090d'/>"
    "<rect x='8' y='8' width='16' height='16' fill='none' stroke='#3ecbff' "
    "stroke-width='1.6' transform='rotate(45 16 16)'/>"
    "<rect x='13' y='13' width='6' height='6' fill='#ffb14a' "
    "transform='rotate(45 16 16)'/></svg>"
).encode()

_sample_lock = threading.Lock()
_prev_sample = None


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


def pack(row):
    stamp = parse_ts(row.get("timestamp", ""))
    if stamp is None:
        return None
    return {
        "t": stamp.isoformat(),
        "temperature_c": num(row.get("temperature_c")),
        "humidity_pct": num(row.get("humidity_pct")),
        "pressure_hpa": num(row.get("pressure_hpa")),
        "gas_ohms": num(row.get("gas_ohms")),
    }


def iter_packed():
    with open(CSV_PATH, newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            item = pack(row)
            if item is not None:
                yield item


def tail_packed(count):
    if count < 1 or not os.path.exists(CSV_PATH):
        return []
    with open(CSV_PATH, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        handle.seek(max(0, size - 16384))
        chunk = handle.read().decode(errors="replace")
    lines = [line for line in chunk.splitlines() if line.strip()]
    if size > 16384 and lines:
        lines = lines[1:]
    packed = []
    for line in lines:
        if line.startswith("timestamp"):
            continue
        try:
            row = next(csv.DictReader([",".join(HEADER), line]))
        except StopIteration:
            continue
        item = pack(row)
        if item is not None:
            packed.append(item)
    if len(packed) > count:
        return packed[-count:]
    return packed


def file_stats():
    if not os.path.exists(CSV_PATH):
        return {"rows": 0, "bytes": 0, "first": None, "last": None, "recent_from": None}
    size = os.path.getsize(CSV_PATH)
    first = None
    count = 0
    last = None
    recent = []
    with open(CSV_PATH, newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            item = pack(row)
            if item is None:
                continue
            count += 1
            if first is None:
                first = item["t"]
            last = item["t"]
            recent.append(item["t"])
            if len(recent) > LARGE_ROWS:
                del recent[0]
    return {
        "rows": count,
        "bytes": size,
        "first": first,
        "last": last,
        "recent_from": recent[0] if recent else None,
    }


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


def readings_between(start, end):
    rows = []
    for item in iter_packed():
        stamp = parse_ts(item["t"])
        if start and stamp < start:
            continue
        if end and stamp > end:
            continue
        rows.append(item)
    return rows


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


def host_payload():
    global _prev_sample
    with _sample_lock:
        if _prev_sample is None:
            _prev_sample = take_sample()
            time.sleep(0.2)
        now, cpu, nets = take_sample()
        prev_now, prev_cpu, prev_nets = _prev_sample
        _prev_sample = (now, cpu, nets)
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


class Handler(BaseHTTPRequestHandler):
    server_version = "lab-dashboard/2.0"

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
            start = parse_ts(query.get("from", [""])[0])
            end = parse_ts(query.get("to", [""])[0])
            if start is None or end is None:
                stats = file_stats()
                end = parse_ts(stats["last"]) if stats["last"] else datetime.now(timezone.utc)
                start = end - timedelta(hours=DEFAULT_HOURS) if end else None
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
        self.send_error(404)

    def do_POST(self):
        if urlparse(self.path).path != "/api/whep":
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        request = Request(
            WHEP_URL,
            data=body,
            method="POST",
            headers={"Content-Type": self.headers.get("Content-Type", "application/sdp")},
        )
        try:
            with urlopen(request, timeout=15) as response:
                payload = response.read()
                status = response.status
                location = response.headers.get("Location")
                content_type = response.headers.get("Content-Type", "application/sdp")
        except HTTPError as error:
            payload = error.read()
            status = error.code
            location = error.headers.get("Location")
            content_type = error.headers.get("Content-Type", "text/plain")
        except URLError as error:
            self.send_json({"error": str(error.reason)}, status=502)
            return
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def main():
    os.chdir(HERE)
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print("lab dashboard on %s:%s" % (HOST, PORT), flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
