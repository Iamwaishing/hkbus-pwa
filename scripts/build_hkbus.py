#!/usr/bin/env python3
"""
HKBus Static Data Pipeline (Zero External Dependencies — Python 3 Stdlib Only)

Fetches 100% official Hong Kong Open Data (data.gov.hk & CSDI):
  1. KMB / LWB routes, stops & route-stops (data.etabus.gov.hk)
  2. Citybus (CTB) routes, route-stops & stops (rt.data.gov.hk)
  3. Transport Department ROUTE_BUS.xml & GTFS (static.data.gov.hk)
     - LWB identification, full & per-stop section fares, two-way section fares
     - Official journey time, Weekday/Saturday/Sunday-PH headway timetables
     - Hong Kong public holiday calendar
  4. CSDI WFS FB_ROUTE_LINE GeoJSON (portal.csdi.gov.hk)
     - Real road geometry polylines (Douglas-Peucker simplified, 5 decimals)

Outputs compact static JSON shards into --out-dir (default: ./data):
  - meta.json
  - routes_summary.json
  - stops_compact.json
  - stop_routes_map.json
  - routes/<route_id>.json
"""

import argparse
import concurrent.futures
import csv
import datetime
import gzip
import hashlib
import html as html_lib
import http.client
import io
import json
import math
import os
import re
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

HEADERS = {
    "User-Agent": BROWSER_UA,
    "Accept": "application/json, application/xml, text/plain, */*",
    "Accept-Language": "zh-HK,zh;q=0.9,en;q=0.8",
    "Accept-Encoding": "gzip, identity",
}

KMB_ROUTE_URL = "https://data.etabus.gov.hk/v1/transport/kmb/route/"
KMB_STOP_URL = "https://data.etabus.gov.hk/v1/transport/kmb/stop"
KMB_ROUTE_STOP_URL = "https://data.etabus.gov.hk/v1/transport/kmb/route-stop"

CTB_HOST = "rt.data.gov.hk"
CTB_ROUTE_URL = "https://rt.data.gov.hk/v2/transport/citybus/route/CTB"

TD_ROUTE_XML_URL = "https://static.data.gov.hk/td/routes-fares-xml/ROUTE_BUS.xml"
TD_GTFS_TC_URL = "https://static.data.gov.hk/td/pt-headway-tc/gtfs.zip"

CSDI_WFS_BASE = (
    "https://portal.csdi.gov.hk/server/services/common/"
    "td_rcd_1638844988873_41214/MapServer/WFSServer"
    "?service=WFS&request=GetFeature&typenames=FB_ROUTE_LINE"
    "&outputFormat=geojson"
)

# Known LWB prefixes as secondary fallback ONLY when TD XML doesn't list the route
LWB_ROUTE_RE = re.compile(
    r"^(?:(?:A3\d|A4\d|E3\d|E4\d|N30|N31|N42|NA3\d|NA4\d|R3\d|R4\d|S1|S64|S65|X33|X36|X40|X43|X47)[A-Z]?|N64)$"
)

# Thread-local HTTPSConnection for fast keep-alive CTB scraping
_tls = threading.local()
_ssl_ctx = ssl.create_default_context()


def log(msg):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def _curl_get_bytes(url, timeout=45):
    cmd = [
        "curl", "-fsSL", "--http2", "--compressed",
        "--max-time", str(int(timeout)),
        "-H", f"User-Agent: {BROWSER_UA}",
        "-H", "Accept: application/json, application/xml, text/plain, */*",
        "-H", "Accept-Language: zh-HK,zh;q=0.9,en;q=0.8",
        url,
    ]
    res = subprocess.run(cmd, capture_output=True, check=True)
    return res.stdout


def http_get_bytes(url, timeout=45, retries=4):
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx) as resp:
                data = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip" or data[:2] == b"\x1f\x8b":
                    data = gzip.decompress(data)
                return data
        except urllib.error.HTTPError as e:
            last_err = e
            # If CloudFront/WAF blocks urllib's HTTP/1.1 TLS fingerprint with 403, try curl --http2
            if e.code == 403:
                try:
                    log(f"  HTTP 403 on {url} via urllib, retrying with curl --http2...")
                    return _curl_get_bytes(url, timeout=timeout)
                except Exception as ce:
                    last_err = f"{e} (curl fallback: {ce})"
            if attempt < retries - 1:
                time.sleep(1.5 * (attempt + 1))
        except Exception as e:
            last_err = e
            if attempt < retries - 1:
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"Failed GET {url}: {last_err}")


def http_get_json(url, timeout=45, retries=3):
    raw = http_get_bytes(url, timeout=timeout, retries=retries)
    return json.loads(raw.decode("utf-8-sig"))


def ctb_get_json(path, retries=3):
    """Fast keep-alive HTTPS GET to rt.data.gov.hk."""
    last_err = None
    for attempt in range(retries):
        conn = getattr(_tls, "ctb_conn", None)
        try:
            if conn is None:
                conn = http.client.HTTPSConnection(CTB_HOST, timeout=18, context=_ssl_ctx)
                _tls.ctb_conn = conn
            conn.request("GET", path, headers={"User-Agent": HEADERS["User-Agent"], "Connection": "keep-alive"})
            resp = conn.getresponse()
            body = resp.read()
            if resp.status == 200:
                return json.loads(body.decode("utf-8-sig"))
            if resp.status == 429 or resp.status >= 500:
                raise RuntimeError(f"HTTP {resp.status}")
            return None
        except Exception as e:
            last_err = e
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
            _tls.ctb_conn = None
            if attempt < retries - 1:
                time.sleep(0.35 * (attempt + 1))
    return None


def haversine_m(lat1, lng1, lat2, lng2):
    r = 6371000.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return r * 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


# Pole-code extractor for KMB/LWB stop names e.g. "旺角鐵路站 (MK01-N-1100-0)" or "(ST934)"
POLE_CODE_RE = re.compile(
    r"\s*[\(（]([A-Z]{2}\d{2,3}(?:-[A-Z0-9-]+)?|[A-Z]\d{1,3}-[A-Z0-9-]+)[\)）]\s*$"
)
EN_KEEP_UPPER = {
    "MTR", "KMB", "CTB", "LWB", "BBI", "HK", "HKU", "CUHK", "HKUST", "POLY",
    "I/C", "PTI", "BT", "B/T", "N/B", "S/B", "E/B", "W/B", "II", "III", "IV",
    "VI", "VII", "VIII", "IX", "HZMB", "KLN", "NT", "TST", "CWB", "SSP",
    "TKO", "TM", "YL", "TSW", "ST", "TP", "KT", "TW", "KC", "MK", "YMT",
    "AWE", "VIP", "YMCA", "YWCA", "SOGO", "IFC", "ICC", "APM", "V", "T1", "T2",
}


def clean_en_title(text):
    """Convert KMB ALL-CAPS English strings into readable Title Case."""
    s = re.sub(r"\s+", " ", str(text or "").strip())
    if not s:
        return ""
    letters = [c for c in s if c.isalpha()]
    if not letters:
        return s
    upper_ratio = sum(1 for c in letters if c.isupper()) / len(letters)
    if upper_ratio < 0.75:
        return s  # Already mixed case (e.g. CTB)

    def repl(match):
        word = match.group(0)
        up = word.upper()
        if up in EN_KEEP_UPPER:
            return up
        if len(up) <= 2 and up in ("OF", "TO", "AT", "IN", "ON", "BY", "OR"):
            return up.lower()
        return word[0].upper() + word[1:].lower()

    out = re.sub(r"[A-Za-z][A-Za-z0-9/']*", repl, s)
    # Capitalize very first character
    if out:
        out = out[0].upper() + out[1:]
    return out


def clean_stop_name(name_tc, name_en):
    tc = re.sub(r"\s+", " ", str(name_tc or "").strip())
    en = re.sub(r"\s+", " ", str(name_en or "").strip())
    pole = ""

    m_tc = POLE_CODE_RE.search(tc)
    if m_tc:
        raw_code = m_tc.group(1)
        pole = raw_code.split("-")[0]
        tc = tc[: m_tc.start()].strip()

    m_en = POLE_CODE_RE.search(en)
    if m_en:
        if not pole:
            pole = m_en.group(1).split("-")[0]
        en = en[: m_en.start()].strip()

    en = clean_en_title(en)
    return tc or en, en or tc, pole


def natural_route_sort_key(route_num):
    s = str(route_num or "").strip().upper()
    m = re.match(r"^([A-Z]*)(\d+)(.*)$", s)
    if not m:
        return (1, s, 0, "")
    prefix, num_str, suffix = m.groups()
    # Pure numeric routes first (prefix == ""), then alphabetical prefixes (A, E, H, N, P, R, S, W, X)
    return (0 if prefix == "" else 1, prefix, int(num_str), suffix)


def simplify_polyline(points, tolerance=0.00011):
    """Iterative Douglas-Peucker simplification for [[lat, lng], ...]."""
    n = len(points)
    if n <= 3:
        return points

    def perp_dist_sq(p, a, b):
        ax, ay = a[0], a[1]
        bx, by = b[0], b[1]
        px, py = p[0], p[1]
        dx = bx - ax
        dy = by - ay
        if dx == 0.0 and dy == 0.0:
            return (px - ax) ** 2 + (py - ay) ** 2
        t = ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)
        t = max(0.0, min(1.0, t))
        cx = ax + t * dx
        cy = ay + t * dy
        return (px - cx) ** 2 + (py - cy) ** 2

    tol_sq = tolerance * tolerance
    keep = [False] * n
    keep[0] = True
    keep[-1] = True
    stack = [(0, n - 1)]

    while stack:
        start, end = stack.pop()
        max_d = -1.0
        idx = -1
        a = points[start]
        b = points[end]
        for i in range(start + 1, end):
            d = perp_dist_sq(points[i], a, b)
            if d > max_d:
                max_d = d
                idx = i
        if max_d > tol_sq and idx != -1:
            keep[idx] = True
            stack.append((start, idx))
            stack.append((idx, end))

    return [points[i] for i in range(n) if keep[i]]


def extract_csdi_polyline(geom):
    """Convert CSDI GeoJSON MultiLineString/LineString ([lng, lat]) to simplified [[lat, lng], ...]."""
    if not geom:
        return []
    gtype = geom.get("type")
    raw_coords = geom.get("coordinates") or []
    pts = []
    if gtype == "LineString":
        segments = [raw_coords]
    elif gtype == "MultiLineString":
        segments = raw_coords
    else:
        return []

    for seg in segments:
        if not seg:
            continue
        for c in seg:
            if len(c) < 2:
                continue
            lat = round(float(c[1]), 5)
            lng = round(float(c[0]), 5)
            if not pts or pts[-1][0] != lat or pts[-1][1] != lng:
                pts.append([lat, lng])

    if len(pts) > 4:
        pts = simplify_polyline(pts, tolerance=0.00012)
    # Hard cap to keep per-route JSON lightweight
    if len(pts) > 260:
        pts = simplify_polyline(pts, tolerance=0.00024)
    return pts


def fetch_kmb_data():
    log("Fetching KMB/LWB routes, stops & route-stops (sequential polite mode)...")
    routes_data = http_get_json(KMB_ROUTE_URL).get("data", [])
    time.sleep(0.5)
    stops_data = http_get_json(KMB_STOP_URL).get("data", [])
    time.sleep(0.5)
    try:
        rs_data = http_get_json(KMB_ROUTE_STOP_URL).get("data", [])
    except Exception:
        # Some edge caches prefer trailing slash
        rs_data = http_get_json(KMB_ROUTE_STOP_URL + "/").get("data", [])

    stops_by_id = {}
    for s in stops_data:
        sid = s.get("stop")
        if not sid:
            continue
        try:
            lat = round(float(s["lat"]), 6)
            lng = round(float(s["long"]), 6)
        except (KeyError, TypeError, ValueError):
            continue
        name_tc, name_en, pole = clean_stop_name(s.get("name_tc"), s.get("name_en"))
        stops_by_id[sid] = {
            "id": sid,
            "nameTc": name_tc,
            "nameEn": name_en,
            "pole": pole,
            "lat": lat,
            "lng": lng,
        }

    rs_map = defaultdict(list)
    for row in rs_data:
        key = (row.get("route", "").strip().upper(), row.get("bound", "").strip().upper(), str(row.get("service_type", "1")).strip())
        try:
            seq = int(row["seq"])
        except (KeyError, ValueError):
            continue
        rs_map[key].append((seq, row.get("stop", "")))

    for key in rs_map:
        rs_map[key].sort(key=lambda x: x[0])

    log(f"  KMB/LWB loaded: {len(routes_data)} route-dirs, {len(stops_by_id)} stops, {len(rs_data)} route-stops")
    return routes_data, stops_by_id, rs_map


def fetch_ctb_data():
    log("Fetching Citybus (CTB) route list...")
    routes_data = http_get_json(CTB_ROUTE_URL).get("data", [])
    route_nums = sorted({r.get("route", "").strip().upper() for r in routes_data if r.get("route")})
    log(f"  CTB routes found: {len(route_nums)}. Fetching outbound/inbound stop lists...")

    rs_tasks = []
    for rnum in route_nums:
        rs_tasks.append((rnum, "O", f"/v2/transport/citybus/route-stop/CTB/{urllib.parse.quote(rnum)}/outbound"))
        rs_tasks.append((rnum, "I", f"/v2/transport/citybus/route-stop/CTB/{urllib.parse.quote(rnum)}/inbound"))

    ctb_rs = {}
    unique_stop_ids = set()

    def fetch_rs(task):
        rnum, bound, path = task
        res = ctb_get_json(path)
        items = (res or {}).get("data") or []
        seq_stops = []
        for row in items:
            try:
                seq = int(row["seq"])
                sid = str(row["stop"]).strip()
            except (KeyError, ValueError):
                continue
            if sid:
                seq_stops.append((seq, sid))
        seq_stops.sort(key=lambda x: x[0])
        return rnum, bound, seq_stops

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for rnum, bound, seq_stops in ex.map(fetch_rs, rs_tasks):
            if seq_stops:
                ctb_rs[(rnum, bound)] = seq_stops
                for _, sid in seq_stops:
                    unique_stop_ids.add(sid)

    log(f"  CTB route-stops loaded: {len(ctb_rs)} active directions, {len(unique_stop_ids)} unique stops. Fetching stop details...")

    stops_by_id = {}

    def fetch_stop(sid):
        res = ctb_get_json(f"/v2/transport/citybus/stop/{urllib.parse.quote(sid)}")
        d = (res or {}).get("data")
        if not d or not d.get("stop"):
            return None
        try:
            lat = round(float(d["lat"]), 6)
            lng = round(float(d["long"]), 6)
        except (KeyError, TypeError, ValueError):
            return None
        name_tc, name_en, pole = clean_stop_name(d.get("name_tc"), d.get("name_en"))
        return {
            "id": str(d["stop"]).strip(),
            "nameTc": name_tc,
            "nameEn": name_en,
            "pole": pole,
            "lat": lat,
            "lng": lng,
        }

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        for st in ex.map(fetch_stop, sorted(unique_stop_ids)):
            if st:
                stops_by_id[st["id"]] = st

    log(f"  CTB stops loaded: {len(stops_by_id)} stops")
    return routes_data, stops_by_id, ctb_rs


def fetch_td_route_xml():
    log("Fetching TD ROUTE_BUS.xml (company codes, full fares, official journey times)...")
    raw = http_get_bytes(TD_ROUTE_XML_URL, timeout=60)
    root = ET.fromstring(raw)

    td_routes_by_id = {}
    td_routes_by_num = defaultdict(list)

    for el in root.findall("ROUTE"):
        rid = (el.findtext("ROUTE_ID") or "").strip()
        co = (el.findtext("COMPANY_CODE") or "").strip().upper()
        rnum = (el.findtext("ROUTE_NAMEE") or el.findtext("ROUTE_NAMEC") or "").strip().upper()
        if not rid or not rnum:
            continue
        if not any(op in co for op in ("KMB", "LWB", "CTB")):
            continue
        try:
            jtime = int(float(el.findtext("JOURNEY_TIME") or 0))
        except ValueError:
            jtime = 0
        try:
            full_fare = float(el.findtext("FULL_FARE") or 0)
        except ValueError:
            full_fare = 0.0
        rec = {
            "routeId": rid,
            "company": co,
            "route": rnum,
            "journeyTime": jtime,
            "fullFare": full_fare,
            "origTc": (el.findtext("LOC_START_NAMEC") or "").strip(),
            "origEn": clean_en_title(el.findtext("LOC_START_NAMEE") or ""),
            "destTc": (el.findtext("LOC_END_NAMEC") or "").strip(),
            "destEn": clean_en_title(el.findtext("LOC_END_NAMEE") or ""),
            "specialType": (el.findtext("SPECIAL_TYPE") or "0").strip(),
            "serviceMode": (el.findtext("SERVICE_MODE") or "R").strip(),
        }
        td_routes_by_id[rid] = rec
        td_routes_by_num[rnum].append(rec)

    log(f"  TD ROUTE_BUS.xml loaded: {len(td_routes_by_id)} KMB/LWB/CTB routes")
    return td_routes_by_id, td_routes_by_num


def hhmmss_to_hhmm(t_str):
    parts = str(t_str or "").strip().split(":")
    if len(parts) < 2:
        return ""
    try:
        h = int(parts[0])
        m = int(parts[1])
        return f"{h:02d}:{m:02d}"
    except ValueError:
        return ""


def fetch_td_gtfs(valid_route_ids):
    log("Fetching TD GTFS (gtfs.zip — section fares, headways, public holidays)...")
    raw = http_get_bytes(TD_GTFS_TC_URL, timeout=90)
    zf = zipfile.ZipFile(io.BytesIO(raw))

    # 1. Calendar -> classify each service_id into wk / sat / sun
    service_bucket = {}
    with zf.open("calendar.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            sid = row.get("service_id", "").strip()
            mon = row.get("monday") == "1"
            tue = row.get("tuesday") == "1"
            wed = row.get("wednesday") == "1"
            thu = row.get("thursday") == "1"
            fri = row.get("friday") == "1"
            sat = row.get("saturday") == "1"
            sun = row.get("sunday") == "1"
            buckets = set()
            if mon or tue or wed or thu or fri:
                buckets.add("wk")
            if sat:
                buckets.add("sat")
            if sun:
                buckets.add("sun")
            service_bucket[sid] = buckets

    # 2. HK Public Holidays from calendar_dates.txt (dates where Sunday service is added or Weekday removed)
    holidays = set()
    if "calendar_dates.txt" in zf.namelist():
        sun_services = {sid for sid, bs in service_bucket.items() if bs == {"sun"}}
        with zf.open("calendar_dates.txt") as f:
            for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
                sid = row.get("service_id", "").strip()
                dt = row.get("date", "").strip()
                exc = row.get("exception_type", "").strip()
                if exc == "1" and sid in sun_services and len(dt) == 8:
                    holidays.add(dt)

    # 3. Section fares from fare_attributes.txt: fare_id = "{route_id}-{route_seq}-{on_seq}-{off_seq}"
    # Store per (route_id, route_seq, on_seq) -> (max_fare, min_fare)
    fare_stats = {}
    with zf.open("fare_attributes.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            fid = row.get("fare_id", "").strip()
            parts = fid.split("-")
            if len(parts) != 4:
                continue
            rid, rseq, on_s, off_s = parts
            if rid not in valid_route_ids:
                continue
            try:
                price = round(float(row["price"]), 1)
                rseq_i = int(rseq)
                on_i = int(on_s)
            except (ValueError, KeyError):
                continue
            k = (rid, rseq_i, on_i)
            cur = fare_stats.get(k)
            if cur is None:
                fare_stats[k] = [price, price]
            else:
                if price > cur[0]:
                    cur[0] = price
                if price < cur[1]:
                    cur[1] = price

    # Group fares by (route_id, route_seq) -> {on_seq: (full_from_stop, min_from_stop)}
    fares_by_rseq = defaultdict(dict)
    for (rid, rseq_i, on_i), (mx, mn) in fare_stats.items():
        fares_by_rseq[(rid, rseq_i)][on_i] = (mx, mn)

    # 4. Frequencies + Trips -> headway timetables per (route_id, route_seq)
    trip_meta = {}
    with zf.open("trips.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            rid = row.get("route_id", "").strip()
            if rid not in valid_route_ids:
                continue
            tid = row.get("trip_id", "").strip()
            sid = row.get("service_id", "").strip()
            parts = tid.split("-")
            if len(parts) < 4:
                continue
            try:
                rseq_i = int(parts[1])
            except ValueError:
                continue
            trip_meta[tid] = (rid, rseq_i, sid, parts[3])

    freq_by_trip = defaultdict(list)
    with zf.open("frequencies.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            tid = row.get("trip_id", "").strip()
            if tid not in trip_meta:
                continue
            st = hhmmss_to_hhmm(row.get("start_time"))
            et = hhmmss_to_hhmm(row.get("end_time"))
            try:
                hw = max(1, round(int(row.get("headway_secs", 0)) / 60))
            except ValueError:
                hw = 0
            if st and et:
                freq_by_trip[tid].append((st, et, hw))

    # Build schedules per (route_id, route_seq) -> {"wk": [...], "sat": [...], "sun": [...]}
    raw_sched = defaultdict(lambda: {"wk": set(), "sat": set(), "sun": set()})
    for tid, (rid, rseq_i, sid, hhmm_raw) in trip_meta.items():
        buckets = service_bucket.get(sid)
        if not buckets:
            continue
        f_entries = freq_by_trip.get(tid)
        if f_entries:
            for st, et, hw in f_entries:
                for b in buckets:
                    raw_sched[(rid, rseq_i)][b].add((st, et, hw))
        else:
            # Fixed departure time (no frequency row)
            if len(hhmm_raw) == 4 and hhmm_raw.isdigit():
                t_fmt = f"{hhmm_raw[:2]}:{hhmm_raw[2:]}"
                for b in buckets:
                    raw_sched[(rid, rseq_i)][b].add((t_fmt, t_fmt, 0))

    schedules_by_rseq = {}
    for k, bmap in raw_sched.items():
        out = {}
        for b in ("wk", "sat", "sun"):
            rows = sorted(bmap[b], key=lambda x: (x[0], x[1], x[2]))
            # Merge adjacent identical headway blocks or keep clean concise rows
            merged = []
            for st, et, hw in rows:
                if merged and hw > 0 and merged[-1][2] == hw and merged[-1][1] == st:
                    merged[-1][1] = et
                elif merged and merged[-1][0] == st and merged[-1][1] == et:
                    # Prefer smaller headway if overlapping
                    if hw > 0 and (merged[-1][2] == 0 or hw < merged[-1][2]):
                        merged[-1][2] = hw
                else:
                    merged.append([st, et, hw])
            if merged:
                out[b] = merged
        if out:
            schedules_by_rseq[k] = out

    # 5. GTFS stop coordinates for accurate route_id <-> KMB/CTB direction alignment
    gtfs_stop_coords = {}
    with zf.open("stops.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            sid = row.get("stop_id", "").strip()
            try:
                gtfs_stop_coords[sid] = (float(row["stop_lat"]), float(row["stop_lon"]))
            except (ValueError, KeyError):
                pass

    # Extract stop sequence list per (route_id, route_seq) using first seen trip
    seen_rseq_trip = {}
    rseq_stops = defaultdict(list)
    with zf.open("stop_times.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            tid = row.get("trip_id", "").strip()
            meta = trip_meta.get(tid)
            if not meta:
                continue
            key = (meta[0], meta[1])
            chosen = seen_rseq_trip.get(key)
            if chosen is None:
                seen_rseq_trip[key] = tid
                chosen = tid
            if tid != chosen:
                continue
            try:
                seq = int(row["stop_sequence"])
            except (ValueError, KeyError):
                continue
            sid = row.get("stop_id", "").strip()
            coord = gtfs_stop_coords.get(sid)
            if coord:
                rseq_stops[key].append((seq, coord[0], coord[1]))

    for k in rseq_stops:
        rseq_stops[k].sort(key=lambda x: x[0])

    log(
        f"  GTFS parsed: {len(fares_by_rseq)} route-dir fares, "
        f"{len(schedules_by_rseq)} schedules, {len(holidays)} HK holidays"
    )
    return fares_by_rseq, schedules_by_rseq, rseq_stops, sorted(holidays)


def fetch_csdi_waypoints():
    log("Fetching CSDI WFS FB_ROUTE_LINE real road waypoints...")
    page_size = 500
    offsets = [0, 500, 1000, 1500, 2000, 2500]

    def fetch_page(start_idx):
        url = f"{CSDI_WFS_BASE}&count={page_size}&startIndex={start_idx}"
        try:
            data = http_get_json(url, timeout=60)
            return data.get("features") or []
        except Exception as e:
            log(f"  CSDI page startIndex={start_idx} warning: {e}")
            return []

    features = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for batch in ex.map(fetch_page, offsets):
            features.extend(batch)

    by_rseq = {}
    by_route_num = defaultdict(list)

    for feat in features:
        props = feat.get("properties") or {}
        rid = str(props.get("ROUTE_ID", "")).strip()
        rseq = props.get("ROUTE_SEQ")
        co = str(props.get("COMPANY_CODE", "")).strip().upper()
        rnum = str(props.get("ROUTE_NAMEE", "")).strip().upper()
        if not rid or not rnum:
            continue
        if not any(op in co for op in ("KMB", "LWB", "CTB")):
            continue
        pts = extract_csdi_polyline(feat.get("geometry"))
        if len(pts) < 2:
            continue
        try:
            rseq_i = int(rseq)
        except (TypeError, ValueError):
            rseq_i = 1
        by_rseq[(rid, rseq_i)] = pts
        by_route_num[rnum].append({
            "routeId": rid,
            "routeSeq": rseq_i,
            "company": co,
            "pts": pts,
        })

    log(f"  CSDI waypoints loaded: {len(by_rseq)} KMB/LWB/CTB route-direction geometries")
    return by_rseq, by_route_num


def classify_kmb_or_lwb(rnum, td_recs):
    for rec in td_recs:
        if "LWB" in rec["company"]:
            return "LWB"
    for rec in td_recs:
        if "KMB" in rec["company"]:
            return "KMB"
    if LWB_ROUTE_RE.match(rnum):
        return "LWB"
    return "KMB"


def build_kmb_stop_objs(seq_stops, stops_by_id):
    out = []
    for seq, sid in seq_stops:
        st = stops_by_id.get(sid)
        if not st:
            continue
        out.append({
            "id": f"kmb-{sid}",
            "kmbId": sid,
            "kmbSeq": seq,
            "ctbId": None,
            "ctbSeq": None,
            "nameTc": st["nameTc"],
            "nameEn": st["nameEn"],
            "pole": st["pole"],
            "lat": st["lat"],
            "lng": st["lng"],
            "fare": None,
            "twoWay": False,
            "minFare": None,
            "offsetMins": 0,
        })
    return out


def build_ctb_stop_objs(seq_stops, stops_by_id):
    out = []
    for seq, sid in seq_stops:
        st = stops_by_id.get(sid)
        if not st:
            continue
        if out and out[-1]["ctbId"] == sid:
            continue
        out.append({
            "id": f"ctb-{sid}",
            "kmbId": None,
            "kmbSeq": None,
            "ctbId": sid,
            "ctbSeq": seq,
            "nameTc": st["nameTc"],
            "nameEn": st["nameEn"],
            "pole": st["pole"],
            "lat": st["lat"],
            "lng": st["lng"],
            "fare": None,
            "twoWay": False,
            "minFare": None,
            "offsetMins": 0,
        })
    return out


def direction_endpoints_dist(stops_a, stops_b):
    if not stops_a or not stops_b:
        return 1e9
    d_start = haversine_m(stops_a[0]["lat"], stops_a[0]["lng"], stops_b[0]["lat"], stops_b[0]["lng"])
    d_end = haversine_m(stops_a[-1]["lat"], stops_a[-1]["lng"], stops_b[-1]["lat"], stops_b[-1]["lng"])
    return d_start + d_end


def _norm_tc_stop(name):
    s = str(name or "").strip()
    # Drop road suffix after comma (CTB style: "香港中央圖書館, 高士威道" -> "香港中央圖書館")
    base = re.split(r"[,，]", s, maxsplit=1)[0]
    base = re.sub(r"[\s\(\)（）\-\.\·／/]", "", base)
    for suf in ("巴士總站", "公共運輸交匯處", "交通交匯處", "轉車站", "總站"):
        if len(base) > len(suf) + 1 and base.endswith(suf):
            base = base[: -len(suf)]
    return base


def stop_name_similar(name_a, name_b):
    a = _norm_tc_stop(name_a)
    b = _norm_tc_stop(name_b)
    if len(a) < 2 or len(b) < 2:
        return False
    if a in b or b in a:
        return True
    # Check any shared 2-char Chinese substring
    for i in range(len(a) - 1):
        sub = a[i : i + 2]
        if sub in b:
            return True
    return False


def align_kmb_to_ctb(kmb_stops, ctb_stops):
    """
    Optimal monotonic DP alignment from kmb_stops to ctb_stops.
    Returns dict {kmb_idx: ctb_idx} maximizing matched count, then minimizing total cost.
    Never injects unmatched CTB stops (which are often other variants concatenated by CTB's flat API).
    """
    m = len(kmb_stops)
    n = len(ctb_stops)
    if m == 0 or n == 0:
        return {}

    # Precompute candidate edges per KMB stop
    edges = []
    for i in range(m):
        ks = kmb_stops[i]
        klat, klng, kname = ks["lat"], ks["lng"], ks.get("nameTc", "")
        row = []
        for j in range(n):
            cs = ctb_stops[j]
            d = haversine_m(klat, klng, cs["lat"], cs["lng"])
            if d > 320.0:
                continue
            sim = stop_name_similar(kname, cs.get("nameTc", ""))
            if d <= 185.0:
                cost = max(0.0, d - (45.0 if sim else 0.0))
                row.append((j, cost))
            elif sim:
                cost = max(0.0, d - 30.0)
                row.append((j, cost))
        edges.append(row)

    # DP table: (matched_count, -total_cost)
    # Using flat 1D row updates + backpointers for speed
    dp_cnt = [[0] * (n + 1) for _ in range(m + 1)]
    dp_neg = [[0.0] * (n + 1) for _ in range(m + 1)]
    # choice: 0=skip kmb (up), 1=skip ctb (left), 2=match (diag)
    choice = [[0] * (n + 1) for _ in range(m + 1)]

    for i in range(1, m + 1):
        edge_map = dict(edges[i - 1])
        prev_cnt_row = dp_cnt[i - 1]
        prev_neg_row = dp_neg[i - 1]
        cur_cnt_row = dp_cnt[i]
        cur_neg_row = dp_neg[i]
        cur_ch_row = choice[i]

        for j in range(1, n + 1):
            # Option 0: skip kmb[i-1]
            best_c = prev_cnt_row[j]
            best_n = prev_neg_row[j]
            best_op = 0

            # Option 1: skip ctb[j-1]
            lc = cur_cnt_row[j - 1]
            ln = cur_neg_row[j - 1]
            if lc > best_c or (lc == best_c and ln > best_n):
                best_c = lc
                best_n = ln
                best_op = 1

            # Option 2: match kmb[i-1] with ctb[j-1]
            cost = edge_map.get(j - 1)
            if cost is not None:
                mc = prev_cnt_row[j - 1] + 1
                mn = prev_neg_row[j - 1] - cost
                if mc > best_c or (mc == best_c and mn > best_n):
                    best_c = mc
                    best_n = mn
                    best_op = 2

            cur_cnt_row[j] = best_c
            cur_neg_row[j] = best_n
            cur_ch_row[j] = best_op

    mapping = {}
    i, j = m, n
    while i > 0 and j > 0:
        op = choice[i][j]
        if op == 2:
            mapping[i - 1] = j - 1
            i -= 1
            j -= 1
        elif op == 1:
            j -= 1
        else:
            i -= 1

    return mapping


def merge_joint_stops(kmb_stops, ctb_stops, precomputed_mapping=None):
    """
    Merge KMB and CTB stop sequences for a jointly operated route direction.
    Uses KMB's exact per-service_type stop sequence as canonical and attaches matching
    ctbId/ctbSeq via monotonic DP alignment, preventing CTB's flat multi-variant API
    from polluting a direction with stops belonging to other variants.
    """
    if not kmb_stops:
        return ctb_stops
    if not ctb_stops:
        return kmb_stops

    mapping = precomputed_mapping if precomputed_mapping is not None else align_kmb_to_ctb(kmb_stops, ctb_stops)
    merged = []
    for idx, ks in enumerate(kmb_stops):
        obj = dict(ks)
        c_idx = mapping.get(idx)
        if c_idx is not None:
            cs = ctb_stops[c_idx]
            obj["ctbId"] = cs["ctbId"]
            obj["ctbSeq"] = cs["ctbSeq"]
        merged.append(obj)
    return merged


def _monotonic_coord_coverage(src_coords, dst_coords, max_dist_m=220.0):
    """
    Fraction of src_coords that appear monotonically in order within dst_coords (<= max_dist_m).
    Returns (coverage_ratio, avg_matched_dist).
    """
    if not src_coords or not dst_coords:
        return 0.0, 1e9
    # Sample up to 14 evenly spaced coordinates from src_coords
    n = len(src_coords)
    if n <= 14:
        sample = src_coords
    else:
        idxs = sorted({round(i * (n - 1) / 13.0) for i in range(14)})
        sample = [src_coords[i] for i in idxs]

    last_j = -1
    matched = 0
    total_d = 0.0
    for slat, slng in sample:
        best_j = -1
        best_d = max_dist_m
        for j in range(last_j + 1, len(dst_coords)):
            d = haversine_m(slat, slng, dst_coords[j][0], dst_coords[j][1])
            if d < best_d:
                best_d = d
                best_j = j
        if best_j != -1:
            matched += 1
            total_d += best_d
            last_j = best_j

    cov = matched / len(sample)
    avg_d = (total_d / matched) if matched > 0 else 1e9
    return cov, avg_d


def match_td_rseq(
    stops,
    rnum,
    op_tags,
    td_routes_by_num,
    rseq_stops,
    csdi_by_rseq,
    csdi_by_rnum,
    schedules_by_rseq=None,
    is_variant=False,
    claimed_td_rseqs=None,
):
    """
    Match a direction's stops to the best TD (route_id, route_seq) for fares, schedules,
    journey time, and CSDI road waypoints.
    Supports exact endpoint + full-stop coverage matching (for variants sharing termini
    with main routes like R8/203C/259X/X42C) and monotonic subsequence coverage (for
    CTB circular half-loops and terminus-extended routes like KMB 49 / CTB N20).
    """
    if not stops:
        return None, None, None, None

    s0 = (stops[0]["lat"], stops[0]["lng"])
    s1 = (stops[-1]["lat"], stops[-1]["lng"])
    sm = (stops[len(stops) // 2]["lat"], stops[len(stops) // 2]["lng"])
    s_coords = [(st["lat"], st["lng"]) for st in stops]

    candidates = td_routes_by_num.get(rnum, [])
    has_co_match = any(any(op in rec["company"] for op in op_tags) for rec in candidates)
    claimed = claimed_td_rseqs or set()
    multi_cand = len(candidates) > 1 or is_variant

    best_td = None
    best_rseq = None
    best_score = 1e9

    for rec in candidates:
        rid = rec["routeId"]
        co = rec["company"]
        co_match = any(op in co for op in op_tags)
        if has_co_match and not co_match:
            continue
        co_penalty = 0.0 if co_match else 4000.0
        spec_penalty = 0.0
        if not is_variant and rec.get("specialType", "0") != "0":
            spec_penalty = 160.0
        elif is_variant and rec.get("specialType", "0") == "0":
            spec_penalty = 60.0

        for rseq in (1, 2):
            sched_days = len((schedules_by_rseq or {}).get((rid, rseq)) or {})
            # For variants, don't let main's 3-day schedule outweigh a closer stop match on a 1-day special TD record
            sched_bonus = (-45.0 * sched_days) if not is_variant else (-10.0 if sched_days > 0 else 40.0)
            claimed_penalty = 420.0 if (is_variant and (rid, rseq) in claimed) else 0.0
            g_stops = rseq_stops.get((rid, rseq))
            if g_stops and len(g_stops) >= 2:
                g0 = (g_stops[0][1], g_stops[0][2])
                g1 = (g_stops[-1][1], g_stops[-1][2])
                gm = (g_stops[len(g_stops) // 2][1], g_stops[len(g_stops) // 2][2])
                cov_pen = 0.0
                if multi_cand:
                    g_coords = [(g[1], g[2]) for g in g_stops]
                    c1, _ = _monotonic_coord_coverage(s_coords, g_coords, 230.0)
                    c2, _ = _monotonic_coord_coverage(g_coords, s_coords, 230.0)
                    # Penalize unmatched stops in either direction (critical for R8/203C/X42C same-termini variants!)
                    cov_pen = (2.0 - c1 - c2) * 900.0
                score = (
                    haversine_m(s0[0], s0[1], g0[0], g0[1])
                    + haversine_m(s1[0], s1[1], g1[0], g1[1])
                    + 0.5 * haversine_m(sm[0], sm[1], gm[0], gm[1])
                    + co_penalty
                    + spec_penalty
                    + sched_bonus
                    + claimed_penalty
                    + cov_pen
                    + abs(len(stops) - len(g_stops)) * 28.0
                )
                if score < best_score:
                    best_score = score
                    best_td = rec
                    best_rseq = rseq
            else:
                pts = csdi_by_rseq.get((rid, rseq))
                if pts and len(pts) >= 2:
                    score = (
                        haversine_m(s0[0], s0[1], pts[0][0], pts[0][1])
                        + haversine_m(s1[0], s1[1], pts[-1][0], pts[-1][1])
                        + co_penalty
                        + spec_penalty
                        + sched_bonus
                        + claimed_penalty
                    )
                    if score < best_score:
                        best_score = score
                        best_td = rec
                        best_rseq = rseq

    if best_score > 2500.0:
        best_td = None
        best_rseq = None

    # Fallback / upgrade via monotonic stop subsequence coverage:
    # Handles (a) CTB circular routes split into O/I halves vs TD single circular rseq=1,
    # (b) CTB flat multi-variant stop lists where endpoints or midpoint shifted,
    # (c) pure-CTB regular directions that accidentally matched a specialType!=0 short trip,
    # (d) recently extended routes whose one terminus shifted >2km vs TD (e.g. KMB 49, CTB N20).
    is_pure_ctb = (op_tags == ["CTB"])
    need_subseq = (best_td is None) or (
        is_pure_ctb and not is_variant and best_td.get("specialType", "0") != "0"
    )
    if need_subseq and candidates:
        sub_best_td = None
        sub_best_rseq = None
        sub_best_score = -1e9

        for rec in candidates:
            rid = rec["routeId"]
            co = rec["company"]
            if has_co_match and not any(op in co for op in op_tags):
                continue
            is_reg = (rec.get("specialType", "0") == "0")
            for rseq in (1, 2):
                g_stops = rseq_stops.get((rid, rseq))
                if not g_stops or len(g_stops) < 2:
                    continue
                g_coords = [(g[1], g[2]) for g in g_stops]
                cov_s_in_g, avg_d1 = _monotonic_coord_coverage(s_coords, g_coords, 230.0)
                cov_g_in_s, avg_d2 = _monotonic_coord_coverage(g_coords, s_coords, 230.0)
                max_cov = max(cov_s_in_g, cov_g_in_s)
                d0 = haversine_m(s0[0], s0[1], g_coords[0][0], g_coords[0][1])
                d1 = haversine_m(s1[0], s1[1], g_coords[-1][0], g_coords[-1][1])
                min_cov_req = 0.55 if (min(d0, d1) < 350.0 and not is_variant) else 0.65
                if max_cov < min_cov_req:
                    continue
                sched_days = len((schedules_by_rseq or {}).get((rid, rseq)) or {})
                avg_d = avg_d1 if cov_s_in_g >= cov_g_in_s else avg_d2
                end_bonus = (0.12 if d0 < 300.0 else 0.0) + (0.12 if d1 < 300.0 else 0.0)
                claimed_pen = -30.0 if (is_variant and (rid, rseq) in claimed) else 0.0
                sc = (
                    max_cov * 100.0
                    + (cov_s_in_g + cov_g_in_s) * 15.0
                    + (22.0 if (not is_variant and is_reg) else 0.0)
                    + (sched_days * (6.0 if not is_variant else 1.5))
                    + end_bonus * 25.0
                    + claimed_pen
                    - (avg_d / 50.0)
                )
                if sc > sub_best_score:
                    sub_best_score = sc
                    sub_best_td = rec
                    sub_best_rseq = rseq

        if sub_best_td is not None:
            if best_td is None or (sub_best_td.get("specialType", "0") == "0" and best_td.get("specialType", "0") != "0"):
                best_td = sub_best_td
                best_rseq = sub_best_rseq

    # Find CSDI polyline: exact (routeId, routeSeq) first, then route-number geometric match
    path = None
    if best_td and best_rseq:
        path = csdi_by_rseq.get((best_td["routeId"], best_rseq))

    if not path:
        best_p_score = 1200.0
        for item in csdi_by_rnum.get(rnum, []):
            pts = item["pts"]
            if len(pts) < 2:
                continue
            sc = haversine_m(s0[0], s0[1], pts[0][0], pts[0][1]) + haversine_m(s1[0], s1[1], pts[-1][0], pts[-1][1])
            if sc < best_p_score:
                best_p_score = sc
                path = pts

    return best_td, best_rseq, path, (rseq_stops.get((best_td["routeId"], best_rseq)) if best_td and best_rseq else None)


def slice_csdi_path_to_stops(path, stops):
    """
    Trim a CSDI road polyline to the sub-segment matching stops[0]..stops[-1].
    Fixes split CTB circular half-loops (which inherit the full round-trip CSDI loop)
    and short-working variants (which inherit the full main-route CSDI polyline).
    Samples multiple stops along the route so circular turnarounds are never cut off.
    """
    if not path or len(path) < 4 or not stops or len(stops) < 2:
        return path
    s0 = (stops[0]["lat"], stops[0]["lng"])
    s1 = (stops[-1]["lat"], stops[-1]["lng"])
    orig_ds = haversine_m(path[0][0], path[0][1], s0[0], s0[1])
    orig_de = haversine_m(path[-1][0], path[-1][1], s1[0], s1[1])
    if max(orig_ds, orig_de) <= 500.0:
        return path

    n = len(path)
    d_start = [haversine_m(p[0], p[1], s0[0], s0[1]) for p in path]
    d_end = [haversine_m(p[0], p[1], s1[0], s1[1]) for p in path]

    # Collect local-minimum candidate indices near stops[0] and stops[-1]
    def _cand_indices(dists):
        cands = []
        for i in range(n):
            if dists[i] > 850.0:
                continue
            prev_d = dists[i - 1] if i > 0 else 1e9
            next_d = dists[i + 1] if i + 1 < n else 1e9
            if dists[i] <= prev_d and dists[i] <= next_d:
                cands.append(i)
        if not cands:
            best_i = min(range(n), key=lambda k: dists[k])
            if dists[best_i] <= 850.0:
                cands.append(best_i)
        return cands

    start_cands = _cand_indices(d_start)
    end_cands = _cand_indices(d_end)
    if not start_cands or not end_cands:
        return path

    # Sample up to 6 interior stops across the whole direction (20%..88%)
    m_cnt = len(stops)
    sample_idxs = sorted({
        max(1, min(m_cnt - 2, int(round(frac * (m_cnt - 1)))))
        for frac in (0.20, 0.40, 0.55, 0.72, 0.85, 0.92)
    }) if m_cnt >= 3 else []
    sample_dists = [
        [haversine_m(p[0], p[1], stops[idx]["lat"], stops[idx]["lng"]) for p in path]
        for idx in sample_idxs
    ]

    best_pair = None
    best_score = 1e18
    for i in start_cands:
        for j in end_cands:
            if j <= i:
                continue
            if sample_dists:
                mins = [min(sd[i : j + 1]) for sd in sample_dists]
                interior_pen = 0.55 * (sum(mins) / len(mins)) + 0.45 * max(mins)
            else:
                interior_pen = 0.0
            sc = d_start[i] + d_end[j] + interior_pen
            if sc < best_score:
                best_score = sc
                best_pair = (i, j)

    if best_pair is None:
        return path
    bi, bj = best_pair
    new_ds, new_de = d_start[bi], d_end[bj]
    if (new_ds + new_de) + 300.0 < (orig_ds + orig_de) and max(new_ds, new_de) <= 850.0:
        sliced = path[bi : bj + 1]
        if len(sliced) >= 2:
            return sliced
    return path


def enrich_stops_fares_and_offsets(stops, td_rec, rseq, fares_by_rseq, gtfs_seq_stops):
    """Attach per-stop section fares, two-way section fare flags, and cumulative offsetMins."""
    if not stops:
        return 0.0, 0

    # 1. Per-stop section fares from GTFS
    dir_full_fare = round(td_rec["fullFare"], 1) if (td_rec and td_rec.get("fullFare")) else 0.0
    fare_map = fares_by_rseq.get((td_rec["routeId"], rseq)) if (td_rec and rseq) else None

    if fare_map:
        if gtfs_seq_stops and len(gtfs_seq_stops) >= 2:
            # Optimal monotonic DP alignment prevents circular routes from jumping ahead
            # to closer opposite-side return-leg stops (which corrupted section fares).
            boarding_stops = stops[:-1]
            pairs = align_gtfs_to_ctb_pairs(gtfs_seq_stops, boarding_stops, max_dist_m=220.0)
            stops[-1]["fare"] = 0.0
            for g_i, s_i in pairs:
                gseq = gtfs_seq_stops[g_i][0]
                if gseq in fare_map:
                    mx, mn = fare_map[gseq]
                    stops[s_i]["fare"] = mx
                    if mn > 0 and mn < mx - 0.05:
                        stops[s_i]["twoWay"] = True
                        stops[s_i]["minFare"] = mn
        else:
            # Direct sequence index match
            for idx, st in enumerate(stops):
                if idx == len(stops) - 1:
                    st["fare"] = 0.0
                    continue
                seq_key = idx + 1
                if seq_key in fare_map:
                    mx, mn = fare_map[seq_key]
                    st["fare"] = mx
                    if mn > 0 and mn < mx - 0.05:
                        st["twoWay"] = True
                        st["minFare"] = mn

        # Fill any unmatched interior stops by carrying forward last known fare
        last_f = dir_full_fare or (fare_map.get(1, (0.0, 0.0))[0])
        for idx, st in enumerate(stops):
            if idx == len(stops) - 1:
                st["fare"] = 0.0
            elif st["fare"] is None:
                st["fare"] = last_f if last_f > 0 else None
            else:
                last_f = st["fare"]

        # Guard against corrupted TD GTFS origin fares (e.g. KMB 61X stops 1..3 listed as $5.1
        # two-way short fare while stop 4 jumps up to fullFare $15.8)
        if dir_full_fare > 0 and len(stops) >= 4:
            s0_f = stops[0].get("fare") or 0.0
            if 0 < s0_f < dir_full_fare - 0.1:
                jump_idx = None
                for idx in range(1, max(2, len(stops) // 2)):
                    sf = stops[idx].get("fare") or 0.0
                    if sf >= dir_full_fare - 0.05:
                        jump_idx = idx
                        break
                if jump_idx is not None:
                    for idx in range(jump_idx):
                        old_f = stops[idx].get("fare") or 0.0
                        if 0 < old_f < dir_full_fare - 0.1:
                            stops[idx]["fare"] = dir_full_fare
                            stops[idx]["twoWay"] = True
                            stops[idx]["minFare"] = old_f

        if dir_full_fare <= 0 and stops[0].get("fare"):
            dir_full_fare = stops[0]["fare"]
    elif dir_full_fare > 0:
        for idx, st in enumerate(stops):
            st["fare"] = 0.0 if idx == len(stops) - 1 else dir_full_fare

    # 2. Cumulative offsetMins weighted by inter-stop distance
    seg_dists = [0.0]
    total_dist = 0.0
    for i in range(1, len(stops)):
        d = max(120.0, haversine_m(stops[i - 1]["lat"], stops[i - 1]["lng"], stops[i]["lat"], stops[i]["lng"]))
        total_dist += d
        seg_dists.append(total_dist)

    jtime = int(td_rec["journeyTime"]) if (td_rec and td_rec.get("journeyTime", 0) > 0) else 0
    if jtime <= 0:
        # Estimate ~20 km/h average urban HK bus speed + 30s per stop
        jtime = max(len(stops), int(round((total_dist / 1000.0) * 3.0 + len(stops) * 0.45)))

    if total_dist > 0:
        for i, st in enumerate(stops):
            st["offsetMins"] = int(round((seg_dists[i] / total_dist) * jtime))
    else:
        for i, st in enumerate(stops):
            st["offsetMins"] = i

    return dir_full_fare, jtime


TD_NOTE_TC_RE = re.compile(
    r"[\(（]([^\)）]*(?:經|不經|不停|途經|繞經|班次|特別|晨早|深夜|短途|星期|假期|上課|加開|為終點|地面段|天橋)[^\)）]*)[\)）]\s*$"
)
TD_NOTE_EN_RE = re.compile(
    r"\(([^)]*(?:via|omit|special|morning|night|short|sunday|holiday|school|express|terminating|flyover)[^)]*)\)\s*$",
    re.I,
)


def _split_td_note(tc_str, en_str):
    tc = str(tc_str or "").strip()
    en = str(en_str or "").strip()
    note_tc = ""
    note_en = ""
    m_tc = TD_NOTE_TC_RE.search(tc)
    if m_tc:
        note_tc = m_tc.group(1).strip()
        tc = tc[: m_tc.start()].strip()
    m_en = TD_NOTE_EN_RE.search(en)
    if m_en:
        note_en = m_en.group(1).strip()
        en = en[: m_en.start()].strip()
    return tc, en, note_tc, note_en


CIRC_TAG_TC_RE = re.compile(r"\s*[\(（]\s*循環線\s*[\)）]\s*")
CIRC_TAG_EN_RE = re.compile(r"\s*\(\s*circular\s*\)\s*", re.I)
TERM_NOTE_TC_RE = re.compile(r"以(.+?)為終[點站]")
TERM_NOTE_EN_RE = re.compile(r"terminating at\s+([^)]+)", re.I)


def _strip_circ_tag(tc_str, en_str):
    tc = CIRC_TAG_TC_RE.sub("", str(tc_str or "")).strip()
    en = CIRC_TAG_EN_RE.sub("", str(en_str or "")).strip()
    return tc, en


def _pick_slash_side(slash_str, stop_name):
    s = str(slash_str or "").strip()
    if "/" not in s and "／" not in s:
        return s
    parts = [p.strip() for p in re.split(r"[/／]", s) if p.strip()]
    if len(parts) < 2:
        return s
    for p in parts:
        if stop_name_similar(p, stop_name):
            return p
    return parts[0]


def align_gtfs_to_ctb_pairs(g_stops, ctb_stops, max_dist_m=220.0):
    """
    Optimal monotonic DP alignment from TD GTFS stops [(gseq, lat, lng), ...]
    into a flat CTB stop list. Returns ordered list of (g_idx, ctb_idx) pairs.
    """
    m = len(g_stops)
    n = len(ctb_stops)
    if m == 0 or n == 0:
        return []

    edges = []
    for i in range(m):
        _, glat, glng = g_stops[i]
        row = []
        for j in range(n):
            d = haversine_m(glat, glng, ctb_stops[j]["lat"], ctb_stops[j]["lng"])
            if d <= max_dist_m:
                row.append((j, d))
        edges.append(row)

    dp_c = [[0] * (n + 1) for _ in range(m + 1)]
    dp_n = [[0.0] * (n + 1) for _ in range(m + 1)]
    ch = [[0] * (n + 1) for _ in range(m + 1)]

    for i in range(1, m + 1):
        emap = dict(edges[i - 1])
        pc, pn = dp_c[i - 1], dp_n[i - 1]
        cc, cn, cch = dp_c[i], dp_n[i], ch[i]
        for j in range(1, n + 1):
            bc, bn, bo = pc[j], pn[j], 0
            if cc[j - 1] > bc or (cc[j - 1] == bc and cn[j - 1] > bn):
                bc, bn, bo = cc[j - 1], cn[j - 1], 1
            cost = emap.get(j - 1)
            if cost is not None:
                mc, mn = pc[j - 1] + 1, pn[j - 1] - cost
                if mc > bc or (mc == bc and mn > bn):
                    bc, bn, bo = mc, mn, 2
            cc[j], cn[j], cch[j] = bc, bn, bo

    pairs = []
    i, j = m, n
    while i > 0 and j > 0:
        op = ch[i][j]
        if op == 2:
            pairs.append((i - 1, j - 1))
            i -= 1
            j -= 1
        elif op == 1:
            j -= 1
        else:
            i -= 1
    pairs.reverse()
    return pairs


def _merge_sched_dicts(base_sched, extra_sched):
    out = {k: list(v) for k, v in (base_sched or {}).items()}
    for k, v in (extra_sched or {}).items():
        if k not in out or not out[k]:
            out[k] = list(v)
    return out


def split_ctb_direction_with_td(ce, dir_id, rnum, td_recs, rseq_stops, schedules_by_rseq):
    """
    Split a flat Citybus (CTB) direction that merges regular + special variants into
    clean separate directions using official TD ROUTE_BUS.xml + GTFS stop sequences.
    Handles BOTH standard two-way CTB routes (e.g. 930) AND circular CTB routes split
    into O/I halves alongside special variants (e.g. 797, 14, 25, 27, 48, 85, 702, 722).
    """
    c_stops = ce["stops"]
    bound = ce["bound"]
    default_dir = {
        "dirId": dir_id,
        "serviceType": "1",
        "kmbDir": None,
        "ctbDir": bound,
        "origTc": ce["origTc"],
        "origEn": ce["origEn"],
        "destTc": ce["destTc"],
        "destEn": ce["destEn"],
        "stops": c_stops,
    }
    if len(c_stops) < 3:
        return [default_dir]

    ctb_tds = [rec for rec in td_recs if "CTB" in rec["company"]]
    if not ctb_tds:
        return [default_dir]

    matched = []
    for rec in ctb_tds:
        rid = rec["routeId"]
        is_td_circ_name = ("循環" in rec["destTc"]) or ("CIRCULAR" in rec["destEn"].upper())
        for rseq in (1, 2):
            gs = rseq_stops.get((rid, rseq))
            if not gs or len(gs) < 2:
                continue
            pairs = align_gtfs_to_ctb_pairs(gs, c_stops, max_dist_m=220.0)
            if len(pairs) < 2:
                continue
            g_idxs = [p[0] for p in pairs]
            c_idxs = [p[1] for p in pairs]
            cov_g = len(pairs) / len(gs)
            sc = schedules_by_rseq.get((rid, rseq)) or {}

            # Mode 1: Full-route match (entire TD direction fits inside CTB stop list)
            if cov_g >= 0.80:
                d0 = haversine_m(gs[0][1], gs[0][2], c_stops[c_idxs[0]]["lat"], c_stops[c_idxs[0]]["lng"])
                d1 = haversine_m(gs[-1][1], gs[-1][2], c_stops[c_idxs[-1]]["lat"], c_stops[c_idxs[-1]]["lng"])
                if d0 <= 260.0 and d1 <= 260.0:
                    matched.append((tuple(c_idxs), rec, rseq, cov_g, sc, False))
                    continue

            # Mode 2: Circular half-loop match (TD is circular full loop, CTB splits into O & I halves)
            is_td_circ = is_td_circ_name or (
                len(gs) >= 6 and haversine_m(gs[0][1], gs[0][2], gs[-1][1], gs[-1][2]) < 350.0
            )
            if is_td_circ and rseq == 1:
                g_span = g_idxs[-1] - g_idxs[0] + 1
                min_half = max(4, int(len(gs) * 0.35))
                if len(pairs) >= min_half and (len(pairs) / max(1, g_span)) >= 0.78:
                    if bound == "O" and g_idxs[0] <= 2:
                        d0 = haversine_m(gs[g_idxs[0]][1], gs[g_idxs[0]][2], c_stops[c_idxs[0]]["lat"], c_stops[c_idxs[0]]["lng"])
                        if d0 <= 260.0:
                            matched.append((tuple(c_idxs), rec, rseq, len(pairs) / g_span, sc, True))
                    elif bound == "I" and g_idxs[-1] >= len(gs) - 3:
                        d1 = haversine_m(gs[g_idxs[-1]][1], gs[g_idxs[-1]][2], c_stops[c_idxs[-1]]["lat"], c_stops[c_idxs[-1]]["lng"])
                        if d1 <= 260.0:
                            matched.append((tuple(c_idxs), rec, rseq, len(pairs) / g_span, sc, True))

    if not matched:
        return [default_dir]

    # Deduplicate identical CTB stop subsets (merging schedules across day-specific TD IDs)
    by_seq = {}
    for seq_t, rec, rseq, cov, sc, is_half in matched:
        sched_blocks = sum(len(v) for v in sc.values())
        rank = (
            0 if rec.get("specialType", "0") == "0" else 1,
            -len(sc),
            -sched_blocks,
            1 if is_half else 0,
            -cov,
        )
        prev = by_seq.get(seq_t)
        if prev is None:
            by_seq[seq_t] = [rank, rec, rseq, seq_t, dict(sc), is_half]
        else:
            if rank < prev[0]:
                merged_sc = _merge_sched_dicts(sc, prev[4])
                by_seq[seq_t] = [rank, rec, rseq, seq_t, merged_sc, is_half]
            else:
                prev[4] = _merge_sched_dicts(prev[4], sc)

    variants = list(by_seq.values())

    def _resolve_termini(rec, rseq, seq_t, is_half):
        first_st = c_stops[seq_t[0]]
        last_st = c_stops[seq_t[-1]]

        if is_half:
            o_raw_tc, o_raw_en, o_n_tc, o_n_en = _split_td_note(rec["origTc"], rec["origEn"])
            d_raw_tc, d_raw_en, d_n_tc, d_n_en = _split_td_note(rec["destTc"], rec["destEn"])
            o_raw_tc, o_raw_en = _strip_circ_tag(o_raw_tc, o_raw_en)
            d_raw_tc, d_raw_en = _strip_circ_tag(d_raw_tc, d_raw_en)
            note_tc = d_n_tc or o_n_tc
            note_en = d_n_en or o_n_en
            if bound == "O":
                o_tc = _pick_slash_side(o_raw_tc, first_st["nameTc"])
                o_en = _pick_slash_side(o_raw_en, first_st["nameEn"])
                d_tc = d_raw_tc
                d_en = d_raw_en
            else:
                o_tc = d_raw_tc
                o_en = d_raw_en
                # Check if TD note specifies a special inbound terminus (e.g. 以將軍澳工業邨為終點 or 經華富往海洋公園)
                m_term_tc = TERM_NOTE_TC_RE.search(note_tc) if note_tc else None
                m_term_en = TERM_NOTE_EN_RE.search(note_en) if note_en else None
                m_to_tc = re.search(r"往([^,，、\s\(\)（）]+)$", note_tc) if (not m_term_tc and note_tc) else None
                if m_term_tc:
                    d_tc = m_term_tc.group(1).strip()
                    d_en = m_term_en.group(1).strip() if m_term_en else last_st["nameEn"]
                    note_tc = ""
                    note_en = ""
                elif m_to_tc and stop_name_similar(m_to_tc.group(1).strip(), last_st["nameTc"]):
                    d_tc = m_to_tc.group(1).strip()
                    m_to_en = re.search(r"\bto\s+([^,)]+)$", note_en, re.I) if note_en else None
                    d_en = m_to_en.group(1).strip() if m_to_en else last_st["nameEn"]
                else:
                    d_tc = _pick_slash_side(o_raw_tc, last_st["nameTc"])
                    d_en = _pick_slash_side(o_raw_en, last_st["nameEn"])
            return o_tc, o_en, d_tc, d_en, note_tc, note_en

        raw_o_tc = rec["origTc"] if rseq == 1 else rec["destTc"]
        raw_o_en = rec["origEn"] if rseq == 1 else rec["destEn"]
        raw_d_tc = rec["destTc"] if rseq == 1 else rec["origTc"]
        raw_d_en = rec["destEn"] if rseq == 1 else rec["origEn"]
        o_tc, o_en, o_note_tc, o_note_en = _split_td_note(raw_o_tc, raw_o_en)
        d_tc, d_en, d_note_tc, d_note_en = _split_td_note(raw_d_tc, raw_d_en)
        o_tc = _pick_slash_side(o_tc, first_st["nameTc"])
        d_tc = _pick_slash_side(d_tc, last_st["nameTc"])
        return o_tc, o_en, d_tc, d_en, (d_note_tc or o_note_tc), (d_note_en or o_note_en)

    # Single TD match: only bind & clean terminus title if regular or covers >=85% of CTB stops
    if len(variants) == 1:
        _, rec, rseq, seq_t, merged_sc, is_half = variants[0]
        if rec.get("specialType", "0") != "0" and len(seq_t) < len(c_stops) * 0.85:
            return [default_dir]
        if ("/" in ce["origTc"] or "／" in ce["origTc"] or "/" in ce["destTc"] or "／" in ce["destTc"]):
            o_tc, o_en, d_tc, d_en, _, _ = _resolve_termini(rec, rseq, seq_t, is_half)
            if o_tc:
                default_dir["origTc"] = o_tc
            if o_en:
                default_dir["origEn"] = o_en
            if d_tc:
                default_dir["destTc"] = d_tc
            if d_en:
                default_dir["destEn"] = d_en
        default_dir["_tdRec"] = rec
        default_dir["_tdRseq"] = rseq
        default_dir["_mergedSched"] = merged_sc
        return [default_dir]

    # Multiple distinct variants -> rank main regular route first, then specials
    def variant_sort_key(item):
        _, rec, _, seq_t, sc, is_half = item
        sched_blocks = sum(len(v) for v in sc.values())
        return (
            0 if rec.get("specialType", "0") == "0" else 1,
            -len(sc),
            -sched_blocks,
            -len(seq_t),
        )

    variants.sort(key=variant_sort_key)

    out_dirs = []
    for idx, (_, rec, rseq, seq_t, merged_sc, is_half) in enumerate(variants):
        o_tc, o_en, d_tc, d_en, note_tc, note_en = _resolve_termini(rec, rseq, seq_t, is_half)
        out_dirs.append({
            "dirId": dir_id,
            "serviceType": str(idx + 1),
            "kmbDir": None,
            "ctbDir": bound,
            "origTc": o_tc or ce["origTc"],
            "origEn": o_en or ce["origEn"],
            "destTc": d_tc or ce["destTc"],
            "destEn": d_en or ce["destEn"],
            "stops": [dict(c_stops[j]) for j in seq_t],
            "_tdRec": rec,
            "_tdRseq": rseq,
            "_mergedSched": merged_sc,
            "_tdNoteTc": note_tc,
            "_tdNoteEn": note_en,
        })

    return out_dirs


def _short_stop_label(name):
    s = str(name or "").strip()
    if not s:
        return ""
    # Strip verbose CTB road suffix after comma (e.g. "M+, 博物館道" -> "M+")
    return re.split(r"[,，]", s, maxsplit=1)[0].strip() or s


def build_variant_label(dir_obj, main_dir, svc_type, td_rec=None):
    if not main_dir:
        return f"特別班次 ({svc_type})", f"Special ({svc_type})"
    note_tc = str(dir_obj.get("_tdNoteTc") or "").strip()
    note_en = str(dir_obj.get("_tdNoteEn") or "").strip()
    if not note_tc and td_rec:
        _, _, d_n_tc, d_n_en = _split_td_note(td_rec.get("destTc", ""), td_rec.get("destEn", ""))
        _, _, o_n_tc, o_n_en = _split_td_note(td_rec.get("origTc", ""), td_rec.get("origEn", ""))
        note_tc = d_n_tc or o_n_tc
        note_en = d_n_en or o_n_en
    if note_tc in ("特別班次", "特別", "特別線"):
        note_tc = ""
        note_en = ""

    same_first_stop = (
        dir_obj.get("stops")
        and main_dir.get("stops")
        and dir_obj["stops"][0].get("id") == main_dir["stops"][0].get("id")
    )
    if same_first_stop and dir_obj["origTc"] != main_dir["origTc"]:
        # Align stale TD XML origin name when both variants start at the exact same physical stop (e.g. 797 LOHAS Park)
        if not stop_name_similar(dir_obj["origTc"], dir_obj["stops"][0].get("nameTc", "")):
            dir_obj["origTc"] = main_dir["origTc"]
            dir_obj["origEn"] = main_dir["origEn"]

    dest_diff = dir_obj["destTc"] != main_dir["destTc"]
    orig_diff = (dir_obj["origTc"] != main_dir["origTc"]) and not same_first_stop

    if orig_diff and dest_diff:
        if note_tc:
            return f"{dir_obj['origTc']}→{dir_obj['destTc']} ({note_tc})", f"{dir_obj['origEn']} → {dir_obj['destEn']} ({note_en or note_tc})"
        return f"{dir_obj['origTc']}→{dir_obj['destTc']}", f"{dir_obj['origEn']} → {dir_obj['destEn']}"
    if dest_diff and note_tc:
        return f"往 {dir_obj['destTc']} ({note_tc})", f"To {dir_obj['destEn']} ({note_en or note_tc})"
    if dest_diff:
        return f"特別往 {dir_obj['destTc']}", f"Special to {dir_obj['destEn']}"
    if orig_diff and note_tc:
        return f"由 {dir_obj['origTc']} ({note_tc})", f"From {dir_obj['origEn']} ({note_en or note_tc})"
    if orig_diff:
        return f"由 {dir_obj['origTc']} 開出", f"From {dir_obj['origEn']}"
    if note_tc:
        return note_tc, note_en or note_tc

    # 1. Distinct extra stop not in main_dir
    main_names = {s["nameTc"] for s in main_dir["stops"]}
    for s in dir_obj["stops"]:
        if s["nameTc"] not in main_names:
            return f"特別經 {_short_stop_label(s['nameTc'])}", f"Special via {_short_stop_label(s['nameEn'])}"

    # 2. Stops omitted compared to main_dir (express / skips stops)
    v_names = {s["nameTc"] for s in dir_obj["stops"]}
    skipped = []
    seen_sk = set()
    for s in main_dir["stops"]:
        nm = s["nameTc"]
        if nm not in v_names and nm not in seen_sk:
            seen_sk.add(nm)
            skipped.append(s)
    if skipped:
        if len(dir_obj["stops"]) <= 2:
            return "直達班次", "Non-stop Express"
        s0_tc = _short_stop_label(skipped[0]["nameTc"])
        s0_en = _short_stop_label(skipped[0]["nameEn"])
        if len(skipped) == 1:
            return f"不停 {s0_tc}", f"Omits {s0_en}"
        return f"不停 {s0_tc} 等{len(skipped)}站", f"Omits {s0_en} (+{len(skipped) - 1})"

    # 3. Same stop set but extra repeat visit (e.g. both-way detour on circular/loop)
    main_counts = defaultdict(int)
    for s in main_dir["stops"]:
        main_counts[s["nameTc"]] += 1
    v_counts = defaultdict(int)
    for s in dir_obj["stops"]:
        v_counts[s["nameTc"]] += 1
    for s in dir_obj["stops"]:
        if v_counts[s["nameTc"]] > main_counts[s["nameTc"]]:
            return f"來回經 {_short_stop_label(s['nameTc'])}", f"Both-way via {_short_stop_label(s['nameEn'])}"

    return f"特別班次 {svc_type}", f"Special {svc_type}"


def disambiguate_variant_labels(ordered):
    """
    Ensure every special variant within the same dirId has a distinct, descriptive pill label.
    Distinguishes colliding siblings by extra stop, omitted stop, or double-visit vs single-visit.
    """
    groups = defaultdict(list)
    for d in ordered:
        if d.get("isVariant"):
            groups[(d["dirId"], d.get("variantLabelTc", ""))].append(d)

    for (did, base_tc), dup_list in groups.items():
        if len(dup_list) < 2:
            continue

        # Precompute stop name counts per colliding variant
        counts_list = []
        stop_en_by_tc = {}
        for d in dup_list:
            cnt = defaultdict(int)
            for s in d["stops"]:
                cnt[s["nameTc"]] += 1
                stop_en_by_tc.setdefault(s["nameTc"], s["nameEn"])
            counts_list.append(cnt)

        # Case A: Circular double-visit vs single-visit on "特別經 <stop>" (e.g. R8, 273A)
        if base_tc.startswith("特別經 "):
            target_stop = base_tc[len("特別經 "):].strip()
            visit_nums = [
                sum(v for k, v in cnt.items() if _short_stop_label(k) == target_stop or k == target_stop)
                for cnt in counts_list
            ]
            if len(set(visit_nums)) == len(dup_list) and max(visit_nums) >= 2 and min(visit_nums) == 1:
                for d, vn in zip(dup_list, visit_nums):
                    base_en = d.get("variantLabelEn", "")
                    en_stop = base_en[len("Special via "):].strip() if base_en.startswith("Special via ") else target_stop
                    if vn >= 2:
                        d["variantLabelTc"] = f"來回經 {target_stop}"
                        d["variantLabelEn"] = f"Both-way via {en_stop}"
                    else:
                        d["variantLabelTc"] = f"單向經 {target_stop}"
                        d["variantLabelEn"] = f"One-way via {en_stop}"
                continue

        # Case B: Differentiate by unique extra stop or omitted stop among colliding siblings
        common_stops = set(counts_list[0].keys())
        union_stops = set()
        for cnt in counts_list:
            common_stops &= set(cnt.keys())
            union_stops |= set(cnt.keys())

        for idx, d in enumerate(dup_list):
            cur_set = set(counts_list[idx].keys())
            others_union = set()
            others_common = None
            for j, cnt in enumerate(counts_list):
                if j == idx:
                    continue
                s_j = set(cnt.keys())
                others_union |= s_j
                others_common = s_j if others_common is None else (others_common & s_j)
            others_common = others_common or set()

            # 1. Stop unique to this variant (not in any colliding sibling)
            uniq_extra = [s for s in d["stops"] if s["nameTc"] not in others_union]
            if uniq_extra:
                ex_tc = _short_stop_label(uniq_extra[0]["nameTc"])
                ex_en = _short_stop_label(uniq_extra[0]["nameEn"])
                if d["variantLabelTc"].startswith("特別經 "):
                    d["variantLabelTc"] = f"{d['variantLabelTc']}・{ex_tc}"
                    d["variantLabelEn"] = f"{d['variantLabelEn']} / {ex_en}"
                else:
                    d["variantLabelTc"] = f"{d['variantLabelTc']} (經{ex_tc})"
                    d["variantLabelEn"] = f"{d['variantLabelEn']} (via {ex_en})"
                continue

            # 2. Stop omitted by this variant that ALL colliding siblings serve
            uniq_omit = [nm for nm in others_common if nm not in cur_set]
            if uniq_omit:
                om_tc = _short_stop_label(uniq_omit[0])
                om_en = _short_stop_label(stop_en_by_tc.get(uniq_omit[0], uniq_omit[0]))
                d["variantLabelTc"] = f"{d['variantLabelTc']} (不停{om_tc})"
                d["variantLabelEn"] = f"{d['variantLabelEn']} (omits {om_en})"
                continue

        # Final safety check: guarantee zero duplicate labels remain
        seen_final = set()
        for d in dup_list:
            lbl = d["variantLabelTc"]
            if lbl in seen_final:
                d["variantLabelTc"] = f"{lbl} ({len(d['stops'])}站)"
                d["variantLabelEn"] = f"{d['variantLabelEn']} ({len(d['stops'])} stops)"
            if d["variantLabelTc"] in seen_final:
                d["variantLabelTc"] = f"{lbl} (班次{d.get('serviceType', '')})"
                d["variantLabelEn"] = f"{d['variantLabelEn']} (#{d.get('serviceType', '')})"
            seen_final.add(d["variantLabelTc"])


def extract_search_keywords(directions):
    """Compact bilingual intermediate-stop keywords (deduplicated against termini already in summary)."""
    tokens = []
    seen = set()

    # Pre-seed with termini already stored in oTc/oEn/dTc/dEn/iTc/iEn/iOTc/iOEn
    for d in directions:
        if d.get("isVariant"):
            continue
        for fld in ("origTc", "destTc", "origEn", "destEn"):
            v = str(d.get(fld) or "").strip().lower()
            if v:
                seen.add(v)

    def add(txt):
        s = str(txt or "").strip()
        if not s:
            return
        # Drop verbose street suffix after comma to keep summary lean
        s = re.split(r"[,，]", s, maxsplit=1)[0].strip()
        if not s:
            return
        low = s.lower()
        if low in seen:
            return
        seen.add(low)
        tokens.append(s)

    for d in directions:
        if d.get("isVariant"):
            continue
        stops = d.get("stops") or []
        if len(stops) > 2:
            # Sample up to 6 evenly spaced intermediate stops so landmarks (紅隧, 旺角, 機場, etc.) match
            step = max(1, len(stops) // 6)
            for idx in range(1, len(stops) - 1, step):
                add(stops[idx]["nameTc"])
                if len(tokens) < 18:
                    add(stops[idx]["nameEn"])

    return " ".join(tokens)[:220]


CTB_NOTICE_HOST = "mobile.citybus.com.hk"
CTB_NOTICE_ROW_RE = re.compile(
    r"window\.open\(['\"](https?://[^'\"]+)['\"]\).*?<font[^>]*>([^<]+)</font><br\s*/?>\s*(.*?)\s*</td>",
    re.S | re.I,
)


def _ctb_notice_get_html(path, retries=2):
    """Fetch HTML from mobile.citybus.com.hk using thread-local keep-alive HTTPS connection."""
    last_err = None
    for attempt in range(retries):
        conn = getattr(_tls, "ctb_notice_conn", None)
        try:
            if conn is None:
                conn = http.client.HTTPSConnection(CTB_NOTICE_HOST, timeout=12, context=_ssl_ctx)
                _tls.ctb_notice_conn = conn
            conn.request("GET", path, headers={"User-Agent": BROWSER_UA, "Accept-Encoding": "gzip"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status == 200:
                if resp.getheader("Content-Encoding", "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", errors="replace")
            last_err = RuntimeError(f"HTTP {resp.status}")
        except Exception as e:
            last_err = e
            try:
                if conn:
                    conn.close()
            except Exception:
                pass
            _tls.ctb_notice_conn = None
        if attempt < retries - 1:
            time.sleep(0.4 * (attempt + 1))
    return ""


def _parse_ctb_notice_html(body):
    """Parse notice rows [(notice_key, date_str, title, https_url)] from Citybus getnotice.php HTML."""
    out = []
    if not body or "noticeitemlist" not in body:
        return out
    seen_keys = set()
    for m in CTB_NOTICE_ROW_RE.finditer(body):
        raw_url = html_lib.unescape(m.group(1).strip())
        if raw_url.startswith("http://"):
            raw_url = "https://" + raw_url[7:]
        dt = html_lib.unescape(m.group(2).strip())
        title = re.sub(r"<[^>]+>", "", m.group(3))
        title = re.sub(r"\s+", " ", html_lib.unescape(title)).strip()
        if not title:
            continue
        # Key by PDF filename (e.g. E202601803a03.pdf) so TC & EN pair cleanly and shared notices deduplicate
        pdf_m = re.search(r"/([^/?#]+\.(?:pdf|jpg|jpeg|png|html?))(?:[?#]|$)", raw_url, re.I)
        nkey = pdf_m.group(1) if pdf_m else hashlib.md5(raw_url.encode("utf-8")).hexdigest()[:12]
        if nkey in seen_keys:
            continue
        seen_keys.add(nkey)
        out.append((nkey, dt, title, raw_url))
    return out


def fetch_ctb_notices_for_routes(route_nums):
    """Fetch bilingual (TC + EN) Citybus passenger notices for all CTB/JOINT routes."""
    rnums = sorted(set(str(r).strip().upper() for r in route_nums if r))
    log(f"Fetching Citybus (CTB) passenger notices for {len(rnums)} routes...")
    t_start = time.time()

    items_map = {}   # nkey -> [date, titleTc, titleEn, url]
    routes_map = {}  # rnum -> [nkey, ...]
    ok_routes = 0

    def fetch_one(rn):
        q_rn = urllib.parse.quote(rn, safe="")
        tc_html = _ctb_notice_get_html(f"/nwp3/getnotice.php?id={q_rn}&syscode=ctb&l=0")
        tc_rows = _parse_ctb_notice_html(tc_html)
        if not tc_rows:
            return rn, bool(tc_html), [], {}
        en_html = _ctb_notice_get_html(f"/nwp3/getnotice.php?id={q_rn}&syscode=ctb&l=1")
        en_rows = _parse_ctb_notice_html(en_html)
        en_by_key = {k: title for k, _, title, _ in en_rows}
        return rn, True, tc_rows, en_by_key

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        for rn, got_resp, tc_rows, en_by_key in ex.map(fetch_one, rnums):
            if got_resp:
                ok_routes += 1
            if not tc_rows:
                continue
            r_keys = []
            for nkey, dt, title_tc, url in tc_rows:
                title_en = en_by_key.get(nkey) or title_tc
                if nkey not in items_map:
                    items_map[nkey] = [dt, title_tc, title_en, url]
                elif items_map[nkey][2] == items_map[nkey][1] and title_en != title_tc:
                    items_map[nkey][2] = title_en
                r_keys.append(nkey)
            if r_keys:
                routes_map[rn] = r_keys

    now_hk = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    payload = {
        "generatedAt": now_hk.isoformat(timespec="seconds"),
        "count": len(items_map),
        "routesCovered": len(routes_map),
        "items": items_map,
        "routes": routes_map,
    }
    log(
        f"  CTB notices loaded in {time.time() - t_start:.1f}s: "
        f"{len(items_map)} unique notices across {len(routes_map)}/{len(rnums)} routes (ok={ok_routes})"
    )
    return payload, ok_routes


def write_ctb_notices_json(out_dir, route_nums=None):
    """Fetch & write compact deduplicated data/ctb_notices.json (preserving prior file on complete outage)."""
    os.makedirs(out_dir, exist_ok=True)
    target_path = os.path.join(out_dir, "ctb_notices.json")

    if not route_nums:
        summary_path = os.path.join(out_dir, "routes_summary.json")
        if os.path.isfile(summary_path):
            with open(summary_path, encoding="utf-8") as f:
                summary = json.load(f)
            route_nums = [r["n"] for r in summary if r.get("op") in ("CTB", "JOINT")]
        else:
            raw = http_get_json(CTB_ROUTE_URL).get("data", [])
            route_nums = [r.get("route", "").strip() for r in raw if r.get("route")]

    payload, ok_routes = fetch_ctb_notices_for_routes(route_nums)
    if ok_routes == 0 and os.path.isfile(target_path):
        log("  WARNING: All CTB notice requests failed; preserving existing ctb_notices.json")
        return False

    tmp_path = target_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp_path, target_path)
    return True


def main():
    parser = argparse.ArgumentParser(description="Build HKBus Live static JSON datasets")
    parser.add_argument("--out-dir", default="data", help="Output directory (default: data)")
    parser.add_argument("--notices-only", action="store_true", help="Only refresh Citybus ctb_notices.json (fast mode)")
    args = parser.parse_args()

    t0 = time.time()
    out_dir = os.path.abspath(args.out_dir)

    if args.notices_only:
        ok = write_ctb_notices_json(out_dir)
        log(f"CTB notices-only refresh finished in {time.time() - t0:.1f}s (ok={ok})")
        return

    routes_dir = os.path.join(out_dir, "routes")
    os.makedirs(routes_dir, exist_ok=True)

    # Clear stale route json files
    for fn in os.listdir(routes_dir):
        if fn.endswith(".json"):
            try:
                os.remove(os.path.join(routes_dir, fn))
            except OSError:
                pass

    # Stage 1: Fetch all official sources concurrently
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        f_kmb = ex.submit(fetch_kmb_data)
        f_ctb = ex.submit(fetch_ctb_data)
        f_td_xml = ex.submit(fetch_td_route_xml)
        f_csdi = ex.submit(fetch_csdi_waypoints)

        kmb_routes_raw, kmb_stops_by_id, kmb_rs_map = f_kmb.result()
        ctb_routes_raw, ctb_stops_by_id, ctb_rs_map = f_ctb.result()
        td_routes_by_id, td_routes_by_num = f_td_xml.result()
        csdi_by_rseq, csdi_by_rnum = f_csdi.result()

    # Stage 2: Parse GTFS (depends on valid TD route IDs)
    fares_by_rseq, schedules_by_rseq, rseq_stops, hk_holidays = fetch_td_gtfs(set(td_routes_by_id.keys()))

    # Stage 3: Group KMB/LWB & CTB routes by route number
    kmb_by_num = defaultdict(list)
    for r in kmb_routes_raw:
        rnum = (r.get("route") or "").strip().upper()
        bound = (r.get("bound") or "").strip().upper()
        svc = str(r.get("service_type") or "1").strip()
        if not rnum or bound not in ("O", "I"):
            continue
        seq_stops = kmb_rs_map.get((rnum, bound, svc))
        if not seq_stops:
            continue
        kmb_by_num[rnum].append({
            "bound": bound,
            "svc": svc,
            "origTc": (r.get("orig_tc") or "").strip(),
            "origEn": clean_en_title(r.get("orig_en") or ""),
            "destTc": (r.get("dest_tc") or "").strip(),
            "destEn": clean_en_title(r.get("dest_en") or ""),
            "stops": build_kmb_stop_objs(seq_stops, kmb_stops_by_id),
        })

    ctb_by_num = {}
    for r in ctb_routes_raw:
        rnum = (r.get("route") or "").strip().upper()
        if not rnum:
            continue
        o_stops = build_ctb_stop_objs(ctb_rs_map.get((rnum, "O"), []), ctb_stops_by_id)
        i_stops = build_ctb_stop_objs(ctb_rs_map.get((rnum, "I"), []), ctb_stops_by_id)
        if not o_stops and not i_stops:
            continue
        orig_tc = (r.get("orig_tc") or "").strip()
        orig_en = clean_en_title(r.get("orig_en") or "")
        dest_tc = (r.get("dest_tc") or "").strip()
        dest_en = clean_en_title(r.get("dest_en") or "")
        dirs = []
        if o_stops:
            dirs.append({
                "bound": "O",
                "origTc": orig_tc,
                "origEn": orig_en,
                "destTc": dest_tc,
                "destEn": dest_en,
                "stops": o_stops,
            })
        if i_stops:
            dirs.append({
                "bound": "I",
                "origTc": dest_tc,
                "origEn": dest_en,
                "destTc": orig_tc,
                "destEn": orig_en,
                "stops": i_stops,
            })
        ctb_by_num[rnum] = dirs

    # Stage 4: Detect Jointly Operated Routes (KMB/LWB + CTB) vs Separate Same-Number Routes
    all_route_nums = sorted(set(kmb_by_num.keys()) | set(ctb_by_num.keys()), key=natural_route_sort_key)

    built_routes = []
    stats = {"kmb": 0, "lwb": 0, "ctb": 0, "joint": 0, "withWaypoints": 0, "totalDirections": 0}

    def finalize_route(route_id, rnum, op_code, ops_list, raw_dirs):
        # Organize directions: main O (dirId=0), main I (dirId=1), then variants sorted by serviceType
        # Sort so serviceType '1' comes first
        raw_dirs.sort(key=lambda d: (0 if d.get("serviceType", "1") == "1" else 1, d.get("dirId", 0), int(d["serviceType"]) if str(d.get("serviceType", "")).isdigit() else 99))

        main_by_dirid = {}
        for d in raw_dirs:
            did = d["dirId"]
            if did not in main_by_dirid:
                d["isVariant"] = False
                main_by_dirid[did] = d
            else:
                d["isVariant"] = True

        # Ensure dirId=0 and dirId=1 main routes appear first, then variants
        ordered = []
        for did in (0, 1):
            if did in main_by_dirid:
                ordered.append(main_by_dirid[did])
        for d in raw_dirs:
            if d["isVariant"]:
                ordered.append(d)

        # Enrich each direction with TD fares, schedules, offsets, CSDI waypoints
        route_has_wp = False
        max_fare = 0.0
        main_td_id_by_dirid = {}
        main_td_rseq_by_dirid = {}
        claimed_td_rseqs = set()
        for d in ordered:
            pre_td = d.pop("_tdRec", None)
            pre_rseq = d.pop("_tdRseq", None)
            pre_sched = d.pop("_mergedSched", None)

            if pre_td is not None and pre_rseq is not None:
                td_rec = pre_td
                td_rseq = pre_rseq
                g_stops = rseq_stops.get((td_rec["routeId"], td_rseq))
                path = csdi_by_rseq.get((td_rec["routeId"], td_rseq))
                if not path and d["stops"]:
                    s0 = (d["stops"][0]["lat"], d["stops"][0]["lng"])
                    s1 = (d["stops"][-1]["lat"], d["stops"][-1]["lng"])
                    best_p_score = 1200.0
                    for item in csdi_by_rnum.get(rnum, []):
                        pts = item["pts"]
                        if len(pts) < 2:
                            continue
                        sc = haversine_m(s0[0], s0[1], pts[0][0], pts[0][1]) + haversine_m(s1[0], s1[1], pts[-1][0], pts[-1][1])
                        if sc < best_p_score:
                            best_p_score = sc
                            path = pts
            else:
                td_rec, td_rseq, path, g_stops = match_td_rseq(
                    d["stops"],
                    rnum,
                    ops_list,
                    td_routes_by_num,
                    rseq_stops,
                    csdi_by_rseq,
                    csdi_by_rnum,
                    schedules_by_rseq=schedules_by_rseq,
                    is_variant=bool(d.get("isVariant")),
                    claimed_td_rseqs=claimed_td_rseqs,
                )
            dir_fare, jtime = enrich_stops_fares_and_offsets(d["stops"], td_rec, td_rseq, fares_by_rseq, g_stops)
            d["fare"] = dir_fare
            d["journeyMins"] = jtime
            if dir_fare > max_fare:
                max_fare = dir_fare

            same_as_main_td = (
                bool(d.get("isVariant"))
                and td_rec is not None
                and (td_rec["routeId"], td_rseq) == main_td_rseq_by_dirid.get(d["dirId"])
            )
            if pre_sched:
                sched = pre_sched
            elif same_as_main_td:
                # Never blindly copy main's full-day timetable onto a special variant when TD has no separate record for it
                sched = None
            else:
                sched = schedules_by_rseq.get((td_rec["routeId"], td_rseq)) if (td_rec and td_rseq) else None
            d["schedule"] = sched or {}

            if path and len(path) >= 2:
                d["path"] = slice_csdi_path_to_stops(path, d["stops"])
                route_has_wp = True
            else:
                d["path"] = []

            if td_rec and td_rseq:
                claimed_td_rseqs.add((td_rec["routeId"], td_rseq))
            if not d["isVariant"]:
                if td_rec:
                    main_td_id_by_dirid[d["dirId"]] = td_rec["routeId"]
                    main_td_rseq_by_dirid[d["dirId"]] = (td_rec["routeId"], td_rseq)
            else:
                distinct_td = td_rec if (td_rec and td_rec["routeId"] != main_td_id_by_dirid.get(d["dirId"])) else None
                lbl_tc, lbl_en = build_variant_label(d, main_by_dirid.get(d["dirId"]), d.get("serviceType", ""), td_rec=distinct_td)
                d["variantLabelTc"] = lbl_tc
                d["variantLabelEn"] = lbl_en
            d.pop("_tdNoteTc", None)
            d.pop("_tdNoteEn", None)

        # Inherit route fullFare if a direction had no TD match (e.g. one-way TD entry with reverse bound in KMB/CTB)
        fallback_fare = max_fare
        if fallback_fare <= 0:
            for rec in td_routes_by_num.get(rnum, []):
                if any(op in rec["company"] for op in ops_list) and rec.get("fullFare", 0) > 0:
                    fallback_fare = round(rec["fullFare"], 1)
                    break
        if fallback_fare > 0:
            if fallback_fare > max_fare:
                max_fare = fallback_fare
            for d in ordered:
                if (d.get("fare") or 0) <= 0 and d["stops"]:
                    d["fare"] = fallback_fare
                    for idx, st in enumerate(d["stops"]):
                        if st.get("fare") is None:
                            st["fare"] = 0.0 if idx == len(d["stops"]) - 1 else fallback_fare

        disambiguate_variant_labels(ordered)

        if route_has_wp:
            stats["withWaypoints"] += 1
        stats["totalDirections"] += len(ordered)

        # Detect circular
        main0 = ordered[0]
        is_circ = (
            "循環" in main0["destTc"]
            or "CIRCULAR" in main0["destEn"].upper()
            or (
                len(main_by_dirid) == 1
                and len(main0["stops"]) >= 4
                and haversine_m(main0["stops"][0]["lat"], main0["stops"][0]["lng"], main0["stops"][-1]["lat"], main0["stops"][-1]["lng"]) < 350.0
            )
        )

        # Colors matching Hong Kong transit identity
        if op_code == "JOINT":
            color, text_color = "#DC2626", "#FFFFFF"
        elif op_code == "KMB":
            color, text_color = "#DC2626", "#FFFFFF"
        elif op_code == "LWB":
            color, text_color = "#EA580C", "#FFFFFF"
        else:
            color, text_color = "#FACC15", "#111827"

        route_obj = {
            "id": route_id,
            "number": rnum,
            "op": op_code,
            "ops": ops_list,
            "color": color,
            "textColor": text_color,
            "fare": round(max_fare, 1),
            "isCircular": is_circ,
            "directions": ordered,
        }
        built_routes.append(route_obj)

    for rnum in all_route_nums:
        k_entries = kmb_by_num.get(rnum, [])
        c_entries = ctb_by_num.get(rnum, [])
        td_recs = td_routes_by_num.get(rnum, [])

        is_joint = False
        if k_entries and c_entries:
            # Check TD company code first (KMB+CTB / LWB+CTB)
            if any(("KMB" in rec["company"] or "LWB" in rec["company"]) and "CTB" in rec["company"] for rec in td_recs):
                is_joint = True
            else:
                # Geometric check: do main KMB and CTB endpoints align within 700m?
                k_main = [e for e in k_entries if e["svc"] == "1"] or k_entries[:1]
                for ke in k_main:
                    for ce in c_entries:
                        if direction_endpoints_dist(ke["stops"], ce["stops"]) < 1400.0:
                            is_joint = True
                            break
                    if is_joint:
                        break

        if is_joint:
            k_op = classify_kmb_or_lwb(rnum, td_recs)
            ops_list = [k_op, "CTB"]
            raw_dirs = []
            used_ctb = set()
            ctb_covered = defaultdict(set)

            for ke in sorted(k_entries, key=lambda x: (0 if x["svc"] == "1" else 1, 0 if x["bound"] == "O" else 1)):
                dir_id = 0 if ke["bound"] == "O" else 1
                k_len = len(ke["stops"])
                best_match = None
                best_key = None

                for idx_c, ce in enumerate(c_entries):
                    mapping = align_kmb_to_ctb(ke["stops"], ce["stops"])
                    matched_n = len(mapping)
                    if k_len == 0:
                        continue
                    k_cov = matched_n / k_len
                    min_req = 1 if k_len == 1 else 2
                    if matched_n < min_req or k_cov < 0.55:
                        continue
                    ep_dist = direction_endpoints_dist(ke["stops"], ce["stops"])
                    cand_key = (round(k_cov, 4), matched_n, -ep_dist)
                    if best_key is None or cand_key > best_key:
                        best_key = cand_key
                        best_match = (idx_c, ce, mapping)

                if best_match is not None:
                    idx_c, ce, mapping = best_match
                    ctb_covered[idx_c].update(mapping.values())
                    if ke["svc"] == "1" or (ce["stops"] and len(ctb_covered[idx_c]) / len(ce["stops"]) >= 0.65):
                        used_ctb.add(idx_c)
                    merged_stops = merge_joint_stops(ke["stops"], ce["stops"], precomputed_mapping=mapping)
                    # Circular joint routes (e.g. 110) may be 1 KMB circular dir paired with 2 CTB bounds (O + I):
                    # attach per-stop ctbId/ctbSeq/ctbDir from the opposite CTB bound for unmatched legs.
                    unmatched_idxs = [i for i, st in enumerate(merged_stops) if not st.get("ctbId")]
                    if len(unmatched_idxs) >= 3 and len(c_entries) >= 2:
                        unmatched_kmb = [merged_stops[i] for i in unmatched_idxs]
                        for idx_c2, ce2 in enumerate(c_entries):
                            if idx_c2 == idx_c:
                                continue
                            m2 = align_kmb_to_ctb(unmatched_kmb, ce2["stops"])
                            if len(m2) >= 3 and len(m2) / len(unmatched_kmb) >= 0.55:
                                for u_pos, c2_idx in m2.items():
                                    orig_i = unmatched_idxs[u_pos]
                                    cs2 = ce2["stops"][c2_idx]
                                    merged_stops[orig_i]["ctbId"] = cs2["ctbId"]
                                    merged_stops[orig_i]["ctbSeq"] = cs2["ctbSeq"]
                                    merged_stops[orig_i]["ctbDir"] = ce2["bound"]
                                ctb_covered[idx_c2].update(m2.values())
                                if ke["svc"] == "1":
                                    used_ctb.add(idx_c2)
                                break
                    raw_dirs.append({
                        "dirId": dir_id,
                        "serviceType": ke["svc"],
                        "kmbDir": ke["bound"],
                        "ctbDir": ce["bound"],
                        "origTc": ke["origTc"] or ce["origTc"],
                        "origEn": ke["origEn"] or ce["origEn"],
                        "destTc": ke["destTc"] or ce["destTc"],
                        "destEn": ke["destEn"] or ce["destEn"],
                        "stops": merged_stops,
                    })
                else:
                    raw_dirs.append({
                        "dirId": dir_id,
                        "serviceType": ke["svc"],
                        "kmbDir": ke["bound"],
                        "ctbDir": None,
                        "origTc": ke["origTc"],
                        "origEn": ke["origEn"],
                        "destTc": ke["destTc"],
                        "destEn": ke["destEn"],
                        "stops": ke["stops"],
                    })

            # Include any unmatched CTB direction
            for idx_c, ce in enumerate(c_entries):
                if idx_c not in used_ctb:
                    dir_id = 0 if ce["bound"] == "O" else 1
                    raw_dirs.append({
                        "dirId": dir_id,
                        "serviceType": "1",
                        "kmbDir": None,
                        "ctbDir": ce["bound"],
                        "origTc": ce["origTc"],
                        "origEn": ce["origEn"],
                        "destTc": ce["destTc"],
                        "destEn": ce["destEn"],
                        "stops": ce["stops"],
                    })

            stats["joint"] += 1
            finalize_route(f"joint-{rnum}", rnum, "JOINT", ops_list, raw_dirs)
        else:
            if k_entries:
                k_op = classify_kmb_or_lwb(rnum, td_recs)
                raw_dirs = []
                for ke in k_entries:
                    dir_id = 0 if ke["bound"] == "O" else 1
                    raw_dirs.append({
                        "dirId": dir_id,
                        "serviceType": ke["svc"],
                        "kmbDir": ke["bound"],
                        "ctbDir": None,
                        "origTc": ke["origTc"],
                        "origEn": ke["origEn"],
                        "destTc": ke["destTc"],
                        "destEn": ke["destEn"],
                        "stops": ke["stops"],
                    })
                stats["lwb" if k_op == "LWB" else "kmb"] += 1
                finalize_route(f"{k_op.lower()}-{rnum}", rnum, k_op, [k_op], raw_dirs)

            if c_entries:
                raw_dirs = []
                for ce in c_entries:
                    dir_id = 0 if ce["bound"] == "O" else 1
                    raw_dirs.extend(
                        split_ctb_direction_with_td(
                            ce, dir_id, rnum, td_recs, rseq_stops, schedules_by_rseq
                        )
                    )
                stats["ctb"] += 1
                finalize_route(f"ctb-{rnum}", rnum, "CTB", ["CTB"], raw_dirs)

    # Sort built_routes cleanly (natural HK route order)
    built_routes.sort(key=lambda r: (natural_route_sort_key(r["number"]), r["id"]))

    # Stage 5: Build routes_summary.json, stops_compact.json, stop_routes_map.json, and per-route files
    log(f"Writing {len(built_routes)} route shards & compact indexes to {out_dir}...")
    routes_summary = []
    stops_registry = {}
    stop_routes_map = defaultdict(list)
    seen_stop_route = set()

    for r in built_routes:
        # Write individual route file
        r_path = os.path.join(routes_dir, f"{r['id']}.json")
        with open(r_path, "w", encoding="utf-8") as f:
            json.dump(r, f, ensure_ascii=False, separators=(",", ":"))

        dirs = r["directions"]
        main_out = next((d for d in dirs if not d["isVariant"] and d["dirId"] == 0), dirs[0])
        main_in = next((d for d in dirs if not d["isVariant"] and d["dirId"] == 1), None)
        out_v = sum(1 for d in dirs if d["isVariant"] and d["dirId"] == 0)
        in_v = sum(1 for d in dirs if d["isVariant"] and d["dirId"] == 1)

        routes_summary.append({
            "id": r["id"],
            "n": r["number"],
            "op": r["op"],
            "ops": r["ops"],
            "c": r["color"],
            "tc": r["textColor"],
            "oTc": main_out["origTc"],
            "oEn": main_out["origEn"],
            "dTc": main_out["destTc"],
            "dEn": main_out["destEn"],
            "iTc": main_in["destTc"] if main_in else "",
            "iEn": main_in["destEn"] if main_in else "",
            "iOTc": main_in["origTc"] if main_in else "",
            "iOEn": main_in["origEn"] if main_in else "",
            "iIdx": dirs.index(main_in) if main_in else -1,
            "f": r["fare"],
            "circ": 1 if r["isCircular"] else 0,
            "oV": out_v,
            "iV": in_v,
            "kw": extract_search_keywords(dirs),
        })

        # Populate stop index & reverse stop->routes map (main directions for Nearby & Same-Stop Board)
        for d_idx, d in enumerate(dirs):
            if d.get("isVariant"):
                continue
            for st in d["stops"]:
                if st.get("kmbId"):
                    sk = f"kmb-{st['kmbId']}"
                    if sk not in stops_registry:
                        stops_registry[sk] = [
                            sk,
                            st["nameTc"],
                            st["nameEn"],
                            st["pole"],
                            round(st["lat"], 5),
                            round(st["lng"], 5),
                        ]
                    dedup_key = (sk, r["id"], d_idx, st["kmbSeq"])
                    if dedup_key not in seen_stop_route:
                        seen_stop_route.add(dedup_key)
                        stop_routes_map[sk].append([
                            r["id"],
                            d_idx,
                            st["kmbSeq"],
                            d.get("serviceType", "1"),
                            d.get("kmbDir") or "O",
                            "" if st["id"] == sk else st["id"],
                        ])

                if st.get("ctbId"):
                    sk = f"ctb-{st['ctbId']}"
                    if sk not in stops_registry:
                        stops_registry[sk] = [
                            sk,
                            st["nameTc"],
                            st["nameEn"],
                            st["pole"],
                            round(st["lat"], 5),
                            round(st["lng"], 5),
                        ]
                    dedup_key = (sk, r["id"], d_idx, st["ctbSeq"])
                    if dedup_key not in seen_stop_route:
                        seen_stop_route.add(dedup_key)
                        stop_routes_map[sk].append([
                            r["id"],
                            d_idx,
                            st["ctbSeq"],
                            "1",
                            st.get("ctbDir") or d.get("ctbDir") or "O",
                            "" if st["id"] == sk else st["id"],
                        ])

    stops_compact = list(stops_registry.values())

    with open(os.path.join(out_dir, "routes_summary.json"), "w", encoding="utf-8") as f:
        json.dump(routes_summary, f, ensure_ascii=False, separators=(",", ":"))

    with open(os.path.join(out_dir, "stops_compact.json"), "w", encoding="utf-8") as f:
        json.dump(stops_compact, f, ensure_ascii=False, separators=(",", ":"))

    with open(os.path.join(out_dir, "stop_routes_map.json"), "w", encoding="utf-8") as f:
        json.dump(stop_routes_map, f, ensure_ascii=False, separators=(",", ":"))

    # Stage 6: Fetch Citybus (CTB + Joint) bilingual passenger notices into compact ctb_notices.json
    ctb_notice_rnums = [r["number"] for r in built_routes if r["op"] in ("CTB", "JOINT")]
    try:
        write_ctb_notices_json(out_dir, ctb_notice_rnums)
    except Exception as e:
        log(f"  WARNING: CTB notices scrape failed ({e}); continuing build")

    now_hk = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    meta = {
        "generatedAt": now_hk.isoformat(timespec="seconds"),
        "generatedDate": now_hk.strftime("%Y%m%d"),
        "counts": {
            "total": len(built_routes),
            "kmb": stats["kmb"],
            "lwb": stats["lwb"],
            "ctb": stats["ctb"],
            "joint": stats["joint"],
            "directions": stats["totalDirections"],
            "stops": len(stops_compact),
            "withWaypoints": stats["withWaypoints"],
        },
        "holidays": hk_holidays,
    }
    with open(os.path.join(out_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    elapsed = time.time() - t0
    log(
        f"Build complete in {elapsed:.1f}s! "
        f"Total routes={len(built_routes)} (KMB={stats['kmb']}, LWB={stats['lwb']}, CTB={stats['ctb']}, Joint={stats['joint']}), "
        f"Waypoints={stats['withWaypoints']}/{len(built_routes)}, Stops={len(stops_compact)}"
    )


if __name__ == "__main__":
    main()
