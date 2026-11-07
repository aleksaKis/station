#!/usr/bin/env python3
"""Lab dashboard: camera stream plus a ranged view of BME680 readings."""

import csv
import json
import os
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

HEADER = ["timestamp", "temperature_c", "humidity_pct", "pressure_hpa", "gas_ohms"]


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


def last_packed():
    if not os.path.exists(CSV_PATH):
        return None
    with open(CSV_PATH, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        handle.seek(max(0, size - 8192))
        chunk = handle.read().decode(errors="replace")
    lines = [line for line in chunk.splitlines() if line.strip()]
    if not lines:
        return None
    start = 1 if "," in lines[0] and not parse_ts(lines[0].split(",", 1)[0]) else 0
    if lines and lines[0].startswith("timestamp"):
        start = 1
    for line in reversed(lines[start:]):
        try:
            row = next(csv.DictReader([",".join(HEADER), line]))
        except StopIteration:
            continue
        item = pack(row)
        if item is not None:
            return item
    return None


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


class Handler(BaseHTTPRequestHandler):
    server_version = "lab-dashboard/1.0"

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
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            self.send_file(os.path.join(HERE, "index.html"), "text/html; charset=utf-8")
            return
        if path == "/api/latest":
            self.send_json({"latest": last_packed()})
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
            stats["latest"] = last_packed()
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
