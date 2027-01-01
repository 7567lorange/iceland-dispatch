from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import base64
import json
import math
import os
import re
import ssl
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

import certifi
SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())

FALLBACK_RUNWAYS = {
    "BIKF": [["RWY 01", 360], ["RWY 19", 180], ["RWY 10", 90], ["RWY 28", 270]],
    "BIRK": [["RWY 01", 358], ["RWY 19", 178], ["RWY 13", 118], ["RWY 31", 298]],
    "BIAR": [["RWY 01", 357], ["RWY 19", 177]],
    "BIEG": [["RWY 03", 21], ["RWY 21", 201]],
}

ICELAND_FREQS = {
    "BIKF": "TWR 118.3",
    "BIRK": "TWR 118.1",
    "BIAR": "TWR 118.2",
    "BIEG": "AFIS 118.1",
    "BIIS": "AFIS 118.1",
    "BIVM": "AFIS 118.1",
    "BIHN": "AFIS 118.1",
    "BIBD": "AFIS 118.1",
    "BIGJ": "AFIS 118.1",
    "BITH": "AFIS 118.1",
    "BIHU": "AFIS 118.1",
    "BIVO": "AFIS 118.1",
    "BIGR": "AFIS 118.1",
    "BIKP": "AFIS 118.1",
    "BISI": "AFIS 118.1",
    "BIBA": "AFIS 118.1",
}

runway_cache = dict(FALLBACK_RUNWAYS)
freq_cache = dict(ICELAND_FREQS)
airport_info_cache = {
    "BIKF": {
        "name": "Keflavik Intl", "lat": 63.985, "lon": -22.6056, "elev_ft": 171,
        "freqs": [["TWR", "118.3"], ["GND", "121.9"], ["ATIS", "128.3"], ["APP", "119.3"], ["DEL", "121.7"]],
        "rwys": [["01/19", 3065, 60, "ASPH"], ["10/28", 3054, 60, "ASPH"]],
    },
    "BIRK": {
        "name": "Reykjavik", "lat": 64.13, "lon": -21.9406, "elev_ft": 48,
        "freqs": [["TWR", "118.1"], ["GND", "121.7"], ["ATIS", "126.8"], ["APP", "119.3"]],
        "rwys": [["01/19", 1567, 45, "ASPH"], ["13/31", 1230, 45, "ASPH"]],
    },
    "BIAR": {
        "name": "Akureyri", "lat": 65.66, "lon": -18.0727, "elev_ft": 6,
        "freqs": [["TWR", "118.2"], ["ATIS", "134.85"], ["APP", "119.3"]],
        "rwys": [["01/19", 2400, 45, "ASPH"]],
    },
    "BIEG": {
        "name": "Egilsstadir", "lat": 65.2833, "lon": -14.4014, "elev_ft": 76,
        "freqs": [["AFIS", "118.1"], ["ATIS", "126.4"]],
        "rwys": [["03/21", 2000, 45, "ASPH"]],
    },
}

awos_history = {}
tracked_bi_airports = {"BIKF", "BIRK", "BIAR", "BIEG"}
history_lock = threading.Lock()


def record_awos_samples(awos_map, now_ms=None):
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    cutoff_ms = now_ms - (65 * 60 * 1000)
    with history_lock:
        for icao, info in awos_map.items():
            ap_hist = awos_history.setdefault(icao, {})
            buckets = {"DEFAULT": info.get("default")}
            for rwy_name, rdata in (info.get("runways") or {}).items():
                buckets[rwy_name] = rdata
            for key, sensor in buckets.items():
                if not sensor:
                    continue
                dq = ap_hist.setdefault(key, deque(maxlen=400))
                if dq and (now_ms - dq[-1]["ts"]) < 12000:
                    continue
                dq.append({
                    "ts": now_ms,
                    "wdir": sensor.get("wdir"),
                    "wspd": sensor.get("wspd", 0),
                    "wgst": sensor.get("wgst"),
                })
                while dq and dq[0]["ts"] < cutoff_ms:
                    dq.popleft()


def get_wind_history(icao, rwy_name, mins=60):
    now_ms = int(time.time() * 1000)
    cutoff_ms = now_ms - (mins * 60 * 1000)
    samples = []
    source = "ISAVIA AWOS"

    with history_lock:
        ap_hist = awos_history.get(icao) or {}
        dq = ap_hist.get(rwy_name) or ap_hist.get("DEFAULT")
        if dq:
            samples = [s for s in dq if s["ts"] >= cutoff_ms]

    if len(samples) < 2:
        try:
            metars = fetch_json("metar", {"ids": icao, "hours": "2"})
            metar_samples = []
            for m in metars:
                obs_time = m.get("obsTime")
                ts_ms = int(obs_time * 1000) if isinstance(obs_time, (int, float)) else now_ms
                if ts_ms >= cutoff_ms:
                    wdir = m.get("wdir")
                    metar_samples.append({
                        "ts": ts_ms,
                        "wdir": int(wdir) % 360 if isinstance(wdir, (int, float)) else None,
                        "wspd": int(m.get("wspd") or 0),
                        "wgst": int(m["wgst"]) if m.get("wgst") is not None else None,
                    })
            if metar_samples:
                metar_samples.sort(key=lambda x: x["ts"])
                if not samples:
                    samples = metar_samples
                    source = "METAR/SPECI"
        except Exception:
            pass

    return {"icao": icao, "rwy": rwy_name, "mins": mins, "source": source, "samples": samples}


def fetch_json(endpoint, params=None):
    host = "https://aviationweather.gov"
    base = host + "/api/data/" + endpoint
    query = "?format=json"
    if params:
        query += "&" + "&".join(f"{k}={v}" for k, v in params.items() if v)
    url = base + query
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.1"})
    try:
        with urllib.request.urlopen(req, timeout=10, context=SSL_CONTEXT) as resp:
            if resp.status == 204:
                return []
            raw = resp.read().decode("utf-8").strip()
            return json.loads(raw) if raw else []
    except Exception:
        return []


def fetch_isavia_snowtams():
    url = "https://" + "avians.is/en/c-preflight-information/snowtam"
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.1"})
    context = ssl.create_default_context(cafile=certifi.where())
    snowtam_map = {}
    try:
        with urllib.request.urlopen(req, timeout=10, context=context) as resp:
            html = resp.read().decode("utf-8", errors="ignore")
        text = re.sub(r"<[^>]+>", " ", html)
        text = re.sub(r"\s+", " ", text)

        matches = re.finditer(r"(SWBI\d{4}\s+([A-Z]{4})\s+\d{8}\s*\([^)]+\))", text)
        for m in matches:
            full_raw = m.group(1).strip()
            icao = m.group(2).strip()
            runways_parsed = {}

            rwy_matches = re.finditer(
                r"\b(?:\d{8}\s+)?(\d{2}[LRC]?)\s+([0-6X]/[0-6X]/[0-6X])\s+\S+\s+\S+\s+([A-Z0-9 /]+?)(?=\s+(?:\d{8}\s+\d{2}|\d{2}\s+[0-6X]/[0-6X]/[0-6X]|\d{2}\s+RWY|ALL\s+|REMARK/|RWY\s+\d{2}|\)))",
                full_raw,
            )
            for rm in rwy_matches:
                base_rwy = rm.group(1)
                codes = rm.group(2)
                desc_raw = rm.group(3).strip()

                parts = [p.strip() for p in desc_raw.split("/") if p.strip() and p.strip() != "NR"]
                unique_desc = []
                for p in parts:
                    if p not in unique_desc:
                        unique_desc.append(p)
                clean_desc = " / ".join(unique_desc) if unique_desc else desc_raw

                runways_parsed[f"RWY {base_rwy}"] = {
                    "codes": codes,
                    "desc": clean_desc,
                }

                num_part = re.match(r"(\d{2})([LRC]?)", base_rwy)
                if num_part:
                    r_num = int(num_part.group(1))
                    r_side = num_part.group(2)
                    opp_num = (r_num + 18) % 36
                    if opp_num == 0:
                        opp_num = 36
                    opp_side = {"L": "R", "R": "L", "C": "C", "": ""}.get(r_side, "")
                    opp_rwy = f"RWY {opp_num:02d}{opp_side}"
                    rev_codes = "/".join(reversed(codes.split("/")))
                    rev_desc = " / ".join(reversed(unique_desc)) if len(unique_desc) > 1 else clean_desc
                    runways_parsed[opp_rwy] = {
                        "codes": rev_codes,
                        "desc": rev_desc,
                    }

            snowtam_map[icao] = {
                "raw": full_raw,
                "runways": runways_parsed,
            }
    except Exception:
        pass
    return snowtam_map


def fetch_isavia_awos(airports):
    awos_map = {}
    context = ssl.create_default_context(cafile=certifi.where())
    bi_airports = [a for a in airports if a.startswith("BI")]

    def fetch_one(icao):
        url = "https://" + "iws.isavia.is/weather/" + icao
        req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.1"})
        try:
            with urllib.request.urlopen(req, timeout=6, context=context) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            data = raw.get("data") or {}
            if not isinstance(data, dict):
                return icao, None

            def extract_sensor(z):
                if not isinstance(z, dict):
                    return None

                def val(k):
                    obj = z.get(k)
                    return obj.get("value") if isinstance(obj, dict) else None

                wdir = val("windDirection2MinutesAvg")
                if wdir is None:
                    wdir = val("windDirection")
                if wdir is None:
                    wdir = val("windDirection10MinutesAvg")

                wspd = val("windSpeed2MinutesAvg")
                if wspd is None:
                    wspd = val("windSpeed")
                if wspd is None:
                    wspd = val("windSpeed10MinutesAvg")

                wgst = val("windSpeed2MinutesMax")
                if wgst is None:
                    wgst = val("windSpeed10MinutesMax")
                if wdir is None and wspd is None:
                    return None
                return {
                    "wdir": int(round(float(wdir))) % 360 if wdir is not None else None,
                    "wspd": int(round(float(wspd))) if wspd is not None else 0,
                    "wgst": int(round(float(wgst))) if (wgst is not None and wspd is not None and (wgst - wspd) >= 3) else None,
                    "tempAir": round(float(val("tempAir")), 1) if val("tempAir") is not None else None,
                    "tempSurface": round(float(val("tempSurface")), 1) if val("tempSurface") is not None else None,
                }

            rwy_sensors = {}
            default_sensor = None
            for zname, zdata in data.items():
                parsed = extract_sensor(zdata)
                if not parsed:
                    continue

                if default_sensor is None:
                    default_sensor = parsed
                m = re.match(r"^(?:rwyTdz|rwy)(\d{2}[LRC]?)$", zname, re.I)
                if m:
                    rwy_sensors["RWY " + m.group(1).upper()] = parsed

            if default_sensor or rwy_sensors:
                return icao, {"default": default_sensor, "runways": rwy_sensors}
        except Exception:
            pass
        return icao, None

    if bi_airports:
        with ThreadPoolExecutor(max_workers=len(bi_airports)) as pool:
            for icao, res in pool.map(fetch_one, bi_airports):
                if res:
                    awos_map[icao] = res
    return awos_map


def background_awos_loop():
    """Keeps a rolling 60-min 1-minute resolution buffer warm for active Icelandic airports."""
    while True:
        try:
            with history_lock:
                targets = list(tracked_bi_airports)
            if targets:
                awos_map = fetch_isavia_awos(targets)
                if awos_map:
                    record_awos_samples(awos_map)
        except Exception:
            pass
        time.sleep(60)


def parse_runways_from_airport_data(airport_obj):
    runways = []
    for rwy in airport_obj.get("runways", ()):
        rwy_id = str(rwy.get("id", ""))
        align = rwy.get("alignment")
        if "/" in rwy_id and align is not None:
            end1, end2 = rwy_id.split("/", 1)
            hdg1 = int(round(float(align))) % 360
            hdg2 = (hdg1 + 180) % 360
            runways.append([f"RWY {end1}", hdg1])
            runways.append([f"RWY {end2}", hdg2])
    return runways


def parse_freq_from_airport_data(airport_obj):
    freqs = airport_obj.get("freqs") or []
    if not isinstance(freqs, list):
        return ""
    for pref in ("TWR", "AFIS", "CTAF", "APP"):
        for f in freqs:
            if not isinstance(f, dict):
                continue
            ftype = str(f.get("type", "")).upper()
            ffreq = str(f.get("freq", "")).strip()
            if pref in ftype and ffreq:
                return f"{pref} {ffreq}"
    return ""


def parse_full_airport_info(airport_obj):
    name = str(airport_obj.get("name") or airport_obj.get("icaoId") or "").strip()
    lat = airport_obj.get("lat")
    lon = airport_obj.get("lon")
    elev_m = airport_obj.get("elev")
    elev_ft = int(round(float(elev_m) * 3.28084)) if elev_m is not None else None

    freqs = []
    for f in (airport_obj.get("freqs") or []):
        if isinstance(f, dict):
            ftype = str(f.get("type") or "").strip().upper()
            ffreq = str(f.get("freq") or "").strip()
            if ftype and ffreq:
                freqs.append([ftype, ffreq])

    rwys = []
    for r in (airport_obj.get("runways") or []):
        if isinstance(r, dict):
            rid = str(r.get("id") or "").strip()
            dim = str(r.get("dimension") or "").strip()
            surf = str(r.get("surface") or "").strip().upper()
            l_m, w_m = None, None
            if "x" in dim.lower():
                parts = dim.lower().split("x")
                try:
                    l_m = int(round(float(parts[0]) * 0.3048))
                    w_m = int(round(float(parts[1]) * 0.3048))
                except ValueError:
                    pass
            if rid:
                rwys.append([rid, l_m, w_m, surf])

    return {
        "name": name,
        "lat": float(lat) if lat is not None else None,
        "lon": float(lon) if lon is not None else None,
        "elev_ft": elev_ft,
        "freqs": freqs,
        "rwys": rwys,
    }


def build_briefing(dep, dest, extras):
    ordered = []
    for code in [dep, dest] + extras:
        c = code.upper().strip()
        if len(c) == 4 and c.isalnum() and c not in ordered:
            ordered.append(c)
    with history_lock:
        for c in ordered:
            if c.startswith("BI"):
                tracked_bi_airports.add(c)
    ids_str = ",".join(ordered)
    missing = [a for a in ordered if a not in runway_cache or a not in freq_cache or a not in airport_info_cache]
    with ThreadPoolExecutor(max_workers=5) as pool:
        f_metar = pool.submit(fetch_json, "metar", {"ids": ids_str})
        f_taf = pool.submit(fetch_json, "taf", {"ids": ids_str})
        f_snow = pool.submit(fetch_isavia_snowtams)
        f_awos = pool.submit(fetch_isavia_awos, ordered)
        f_ap = pool.submit(fetch_json, "airport", {"ids": ",".join(missing)}) if missing else None
        metars, tafs, snowtam_map, awos_map = f_metar.result(), f_taf.result(), f_snow.result(), f_awos.result()
        if awos_map:
            record_awos_samples(awos_map)
        if f_ap:
            for ap in f_ap.result():
                icao = ap.get("icaoId")
                if not icao:
                    continue
                parsed = parse_runways_from_airport_data(ap)
                if parsed:
                    runway_cache[icao] = parsed
                if icao not in freq_cache:
                    parsed_freq = parse_freq_from_airport_data(ap)
                    if parsed_freq:
                        freq_cache[icao] = parsed_freq
                if icao not in airport_info_cache:
                    airport_info_cache[icao] = parse_full_airport_info(ap)
    now_utc = datetime.now(timezone.utc)
    return {
        "timestamp": now_utc.strftime("%d %b %H:%MZ"),
        "timestamp_ms": int(now_utc.timestamp() * 1000),
        "dep": dep,
        "dest": dest,
        "airports": ordered,
        "metar_map": {m["icaoId"]: m for m in metars if m.get("icaoId")},
        "taf_map": {t["icaoId"]: t for t in tafs if t.get("icaoId")},
        "snowtam_map": snowtam_map,
        "awos_map": awos_map,
        "runway_cache": runway_cache,
        "freq_cache": freq_cache,
        "airport_info": airport_info_cache,
    }


radar_index_cache = {"ts": 0, "frames": [], "host": "https://rainviewer.com"}
radar_tile_cache = {}
radar_lock = threading.Lock()


def fetch_radar_frames():
    now = time.time()
    default_host = "https://" + ".".join(["tilecache", "rainviewer", "com"])
    with radar_lock:
        if now - radar_index_cache["ts"] < 120 and radar_index_cache["frames"]:
            return radar_index_cache["host"], radar_index_cache["frames"]
    api_host = "https://" + ".".join(["api", "rainviewer", "com"])
    url = api_host + "/public/weather-maps.json"
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.1"})
    context = ssl.create_default_context(cafile=certifi.where())
    try:
        with urllib.request.urlopen(req, timeout=8, context=context) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        host = raw.get("host") or default_host
        past = ((raw.get("radar") or {}).get("past") or [])[-8:]
        frames = [{"time": f["time"], "path": f["path"]} for f in past if f.get("path")]
        if frames:
            with radar_lock:
                radar_index_cache["ts"] = now
                radar_index_cache["host"] = host
                radar_index_cache["frames"] = frames
            return host, frames
    except Exception:
        pass
    with radar_lock:
        return radar_index_cache["host"] or default_host, radar_index_cache["frames"]


def fetch_radar_tile(path, z, x, y):
    key = f"{path}:{z}:{x}:{y}"
    with radar_lock:
        if key in radar_tile_cache:
            return radar_tile_cache[key]
    host, _ = fetch_radar_frames()
    tile_url = f"{host}{path}/256/{z}/{x}/{y}/2/1_1.png"
    req = urllib.request.Request(tile_url, headers={"User-Agent": "NorthAtlanticBrief/3.1"})
    context = ssl.create_default_context(cafile=certifi.where())
    try:
        with urllib.request.urlopen(req, timeout=8, context=context) as resp:
            png_bytes = resp.read()
        with radar_lock:
            if len(radar_tile_cache) > 250:
                radar_tile_cache.clear()
            radar_tile_cache[key] = png_bytes
        return png_bytes
    except Exception:
        return None
        
def make_icon_png(size=512):
    rows = []
    cx = cy = size / 2.0
    r_outer = size * 0.42
    r_inner = size * 0.39
    for y in range(size):
        row = bytearray([0])
        for x in range(size):
            dx, dy = x - cx, y - cy
            dist = (dx * dx + dy * dy) ** 0.5
            r, g, b = 15, 23, 42
            if r_inner <= dist <= r_outer:
                r, g, b = 56, 189, 248
            nx, ny = dx / size, dy / size
            in_fuselage = abs(nx) <= 0.032 and -0.26 <= ny <= 0.25
            in_wings = abs(nx) <= 0.26 and (-0.04 + abs(nx) * 0.28) <= ny <= (0.04 + abs(nx) * 0.18)
            in_tail = abs(nx) <= 0.10 and (0.17 + abs(nx) * 0.35) <= ny <= (0.23 + abs(nx) * 0.25)
            if in_fuselage or in_wings or in_tail:
                r, g, b = 248, 250, 252
            row.extend((r, g, b, 255))
        rows.append(bytes(row))
    raw = b"".join(rows)

    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b"")


ICON_192_PNG = make_icon_png(192)
ICON_PNG = make_icon_png(512)
import base64
ICON_DATA_URI = "data:image/png;base64," + base64.b64encode(ICON_PNG).decode("ascii")
        

MOBILE_HTML = """<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
<meta name="apple-mobile-web-app-capable" content="yes" />
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
<title>Iceland Dispatch</title>
<link rel="manifest" href="/manifest.json" />
<link rel="icon" type="image/png" href=\"""" + ICON_DATA_URI + """\" />
<link rel="apple-touch-icon" sizes="180x180" href=\"""" + ICON_DATA_URI + """\" />
<style>
  :root { --bg:#0f172a; --panel:#1e293b; --border:#334155; --sky:#38bdf8; --green:#4ade80; --amber:#facc15; --red:#f87171; --text:#f1f5f9; --muted:#94a3b8; }
  * { box-sizing:border-box; margin:0; padding:0; -webkit-tap-highlight-color:transparent; }
  body { background:var(--bg); color:var(--text); font-family:-apple-system,BlinkMacSystemFont,sans-serif; padding:7px 12px 28px; font-size:15px; }
  .topbar { display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:6px; margin-bottom:10px; }
  .brand-col { display:flex; align-items:center; gap:6px; order:1; }
  .title { font-family:"SF Mono",Menlo,monospace; font-weight:800; color:var(--sky); font-size:15px; letter-spacing:-0.3px; margin-right:2px; }
  .status { order:2; background:var(--panel); border:1px solid var(--border); border-radius:8px; height:38px; display:flex; align-items:center; padding:0 10px; font-size:11.5px; color:var(--green); font-family:"SF Mono",Menlo,monospace; font-weight:700; white-space:nowrap; }
  .status.aging { color:var(--amber); border-color:rgba(250,204,21,0.4); }
  .status.stale { color:var(--red); border-color:rgba(248,113,113,0.45); }
  .right-tools { display:flex; align-items:center; gap:10px; order:3; }
  .calc-btn { background:rgba(234,179,8,0.10); color:#fde68a; border:1px solid rgba(234,179,8,0.55); border-radius:8px; padding:0 14px; height:38px; font-family:"SF Mono",Menlo,monospace; font-weight:800; font-size:12.5px; letter-spacing:0.5px; cursor:pointer; }
  .calc-btn:active { background:rgba(234,179,8,0.22); transform:scale(0.97); }
  .tool-divider { width:1px; height:24px; background:var(--border); }
  .zoom-grp { display:flex; gap:4px; }
  .zoom-grp .btn { height:38px; padding:0 10px; font-size:12.5px; border-radius:8px; }
  .mode-btn { background:#1e293b; color:var(--sky); border:1px solid var(--sky); font-family:"SF Mono",Menlo,monospace; font-weight:800; height:38px; padding:0 10px; font-size:12px; border-radius:8px; cursor:pointer; }
  .mode-btn.comm { background:#0284c7; color:white; border-color:var(--sky); }
  .info-btn { background:#1e293b; color:#cbd5e1; border:1px solid #64748b; border-radius:8px; height:38px; min-width:38px; padding:0 9px; font-family:"SF Mono",Menlo,monospace; font-weight:800; font-size:13px; cursor:pointer; }

  @media (max-width: 480px) {
    .topbar { flex-wrap: nowrap; gap: 4px; }
    .brand-col { gap: 4px; flex-shrink: 0; }
    .title { font-size: 13px; margin-right: 0; }
    .mode-btn { height: 32px; padding: 0 7px; font-size: 11px; flex-shrink: 0; }
    .info-btn { height: 32px; min-width: 30px; padding: 0 6px; font-size: 12px; flex-shrink: 0; }
    .status { height: 32px; padding: 0 6px; font-size: 10.5px; flex-shrink: 0; }
    .right-tools { gap: 5px; flex-shrink: 0; }
    .calc-btn { height: 32px; padding: 0 8px; font-size: 11px; flex-shrink: 0; }
    .tool-divider { display: none; }
    .zoom-grp { gap: 3px; flex-shrink: 0; }
    .zoom-grp .btn { height: 32px; padding: 0 7px; font-size: 11px; flex-shrink: 0; }
  }

  .disclaimer { background:#1e293b; border-left:3px solid var(--amber); border-radius:6px; padding:7px 10px; margin-bottom:9px; font-size:11.5px; line-height:1.38; color:#cbd5e1; }
  .disclaimer strong { color:#fde047; }
  .disclaimer a { color:var(--sky); text-decoration:underline; }
  .field-grp { position:relative; flex:1; min-width:0; }
  .field-lbl { position:absolute; top:4px; left:7px; font-size:8.5px; font-weight:800; color:rgba(148,163,184,0.75); font-family:"SF Mono",Menlo,monospace; letter-spacing:0.4px; pointer-events:none; z-index:1; }
  .route-row { display:flex; gap:6px; padding-bottom:10px; margin-bottom:10px; border-bottom:1px solid #1e293b; align-items:center; }
  .route-row input { width:100%; background:#0b1220; border:1px solid #334155; border-bottom:1.5px solid #475569; border-radius:8px; color:#f8fafc; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:14px; padding:14px 2px 5px; text-align:center; text-transform:uppercase; }
  .route-row .btn { height:41px; width:50px; padding:0; flex-shrink:0; background:#10b981; color:#052e16; font-weight:800; }
  .fav-row { display:flex; gap:6px; margin-bottom:12px; }
  .fav-btn { flex:1; min-width:0; background:#0f2942; border:1px solid #1e4976; border-radius:8px; color:var(--sky); font-family:"SF Mono",Menlo,monospace; font-weight:800; font-size:14px; padding:9px 2px; text-align:center; cursor:pointer; box-shadow:0 2px 4px rgba(0,0,0,0.25); }
  .fav-btn.active-ap { border:2px solid var(--sky); background:#0284c7; color:white; }
  .fav-btn:disabled { opacity:0.35; cursor:default; box-shadow:none; }
  .rwy-card { display:flex; flex-direction:column; background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; font-family:"SF Mono",Menlo,monospace; }
  .rwy-bottom { margin-top:6px; padding-top:6px; border-top:1.5px dashed #64748b; cursor:pointer; border-radius:0 0 6px 6px; transition:background 0.12s ease; }
  .rwy-bottom:active { background:rgba(56,189,248,0.12); }
  .rwy-footer { display:flex; justify-content:space-between; align-items:center; margin-top:6px; font-size:0.75em; font-weight:800; }
  .rwy-freq { color:#cbd5e1; }
  .rwy-more { color:var(--sky); background:rgba(56,189,248,0.14); border:1px solid rgba(56,189,248,0.35); border-radius:4px; padding:1px 5px; font-size:0.88em; }
  .rwy-cond { font-weight:800; font-size:0.87em; }
  .best-tag { display:inline-block; background:rgba(56,189,248,0.16); color:var(--sky); border:1px solid rgba(56,189,248,0.35); border-radius:4px; padding:1px 5px; font-size:0.68em; font-weight:800; margin-bottom:3px; letter-spacing:0.3px; }
  .best-tag.caution { background:rgba(250,204,21,0.18); color:var(--amber); border-color:rgba(250,204,21,0.45); }
  .best-tag.warning { background:rgba(248,113,113,0.2); color:var(--red); border-color:rgba(248,113,113,0.5); }
  .btn { background:#0284c7; color:white; border:none; border-radius:8px; padding:8px 12px; font-weight:700; font-size:13.5px; cursor:pointer; }
  .sticky-hdr { position: sticky; top: 0; z-index: 50; background: var(--bg); padding: 6px 12px; margin: 0 -12px 10px; border-bottom: 1px solid var(--border); }
  .wind-banner { background:var(--panel); border-left:4px solid var(--sky); border-radius:6px; padding:7px 10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:12px; line-height:1.35; }
  .wind-row { display:flex; align-items:center; gap:6px; }
  .wind-row .wind-banner { flex:1; min-width:0; }
  .sticky-zoom { display:none; gap:4px; flex-shrink:0; }
  .sticky-zoom.show { display:flex; }
  .sticky-zoom .btn { padding:6px 10px; font-size:13px; }
  .rwy-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(11.5em, 1fr)); gap:8px; margin-bottom:16px; }
  .rwy-name { font-weight:800; font-size:1em; color:#f8fafc; }
  .rwy-wind { color:var(--sky); font-weight:700; margin-top:3px; font-size:0.87em; }
  .rwy-xw { font-weight:700; margin-top:2px; font-size:0.87em; }
  .rwy-hw { margin-top:2px; font-size:0.8em; }
  .rwy-temp { margin-top:4px; font-size:0.78em; color:#cbd5e1; line-height:1.35; }
  .rwy-desc { font-size:0.75em; color:var(--muted); margin-top:2px; }
  .rwy-top { display:flex; justify-content:space-between; align-items:flex-start; gap:6px; }
  .rwy-top > div:first-child { min-width:0; }
  .wind-dial { position:relative; width:68px; height:68px; flex-shrink:0; border:2px solid rgba(56,189,248,0.78); border-radius:50%; background:radial-gradient(circle at 35% 30%, #172a45 0%, #0b1324 100%); display:flex; align-items:center; justify-content:center; cursor:pointer; box-shadow:0 3px 12px rgba(2,6,23,0.65), inset 0 0 8px rgba(56,189,248,0.18); transition:transform 0.12s ease, border-color 0.15s ease; }
  .wind-dial:active { transform:scale(0.95); border-color:var(--sky); }
  .wind-dial .n-lbl, .wind-dial .s-lbl { position:absolute; left:50%; transform:translateX(-50%); background:var(--panel); padding:0 4px; font-size:8.5px; font-weight:800; line-height:1; border-radius:3px; }
  .wind-dial .n-lbl { top:-5px; color:var(--sky); }
  .wind-dial .s-lbl { bottom:-5px; color:#cbd5e1; border:1px solid rgba(56,189,248,0.45); }
  .rose-backdrop { position:fixed; inset:0; background:rgba(2,6,23,0.84); backdrop-filter:blur(3px); display:none; align-items:center; justify-content:center; padding:12px; z-index:200; }
  .rose-backdrop.open { display:flex; }
  .rose-modal { position: relative; width:94vw; max-width:480px; height:76vh; max-height:88vh; background:var(--panel); border:2px solid var(--sky); border-radius:14px; padding:22px 16px 18px; box-shadow:0 20px 50px rgba(0,0,0,0.85); font-family:"SF Mono",Menlo,monospace; display:flex; flex-direction:column; justify-content:space-between; overflow:visible; }
  .rose-hdr { display:flex; justify-content:space-between; align-items:flex-start; gap:8px; margin-bottom:10px; flex-shrink:0; }
  .rose-hdr > div:first-child { min-width: 0; flex: 1; }
  .rose-title { font-weight: 800; font-size: 16px; color: #f8fafc; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .rose-sub { font-size: 11px; color: var(--muted); margin-top: 2px; height: 15px; line-height: 15px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .rose-hdr-btns { display:flex; align-items:center; gap:6px; flex-shrink:0; }
  .layer-pill { background:#0f172a; border:1px solid #475569; color:var(--muted); border-radius:6px; padding:5px 8px; font-family:"SF Mono",Menlo,monospace; font-size:11px; font-weight:800; cursor:pointer; white-space:nowrap; }
  .layer-pill.on { background:rgba(56,189,248,0.18); border-color:var(--sky); color:var(--sky); }
  .rose-close, .rwy-zoom-close { position:absolute; top:-12px; left:-8px; z-index:20; background:#334155; border:2px solid var(--sky); color:#f8fafc; width:34px; height:34px; border-radius:50%; font-weight:800; cursor:pointer; font-size:16px; box-shadow:0 4px 12px rgba(0,0,0,0.6); display:flex; align-items:center; justify-content:center; }
  .rose-close:active, .rwy-zoom-close:active { transform:scale(0.92); background:#475569; }
  .rwy-zoom-wrap { width:94vw; max-width:480px; position:relative; }
  .rwy-zoom-wrap .rwy-card { font-size:1.85em; padding:22px 18px; height:76vh; max-height:88vh; justify-content:space-between; border:2px solid var(--sky); box-shadow:0 20px 50px rgba(0,0,0,0.85); }
  .rwy-zoom-wrap .wind-dial { width:118px; height:118px; }
  .rwy-zoom-wrap .wind-dial svg { width:98px; height:98px; }
  .rwy-zoom-snow { display:none; }
  .rwy-zoom-wrap .rwy-zoom-snow { display:block; background:#0f172a; border:1px solid rgba(250,204,21,0.45); border-radius:8px; padding:8px 10px; font-size:0.46em; line-height:1.4; color:#fde047; overflow-y:auto; max-height:24vh; overflow-wrap:anywhere; margin:4px 0; }
  .rwy-zoom-snow-lbl { font-size:0.85em; font-weight:800; color:var(--amber); letter-spacing:0.4px; margin-bottom:3px; }  
  .info-list { font-size:14px; line-height:1.55; color:#cbd5e1; margin-bottom:10px; }
  .ap-scroll { flex:1; min-height:0; overflow-y:auto; padding-right:2px; }
  .ap-sec { background:#0f172a; border:1px solid var(--border); border-radius:10px; padding:12px 14px; margin-bottom:10px; }
  .ap-sec-hdr { font-size:11.5px; font-weight:800; color:var(--sky); letter-spacing:0.5px; margin-bottom:8px; }
  .ap-grid, .ap-row, .calc-res { font-size:14.5px; padding:6px 0; }
  .ap-grid { display:grid; grid-template-columns:1fr 1fr; gap:5px 10px; }
  .ap-row, .calc-res { display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid rgba(51,65,85,0.45); }
  .ap-row:last-child, .calc-res:last-child { border-bottom:none; }
  .limit-box { background:#0f172a; border:1px solid var(--border); border-radius:10px; padding:12px 14px; margin-bottom:0; }
  .limit-row { display:flex; gap:10px; margin-top:8px; }
  .limit-row input, .calc-inp { width:100%; background:#1e293b; border:1px solid #475569; color:#f8fafc; font-family:"SF Mono",Menlo,monospace; font-weight:800; font-size:17px; padding:18px 8px 7px; border-radius:8px; text-align:center; }
  .limit-actions { display:flex; gap:8px; margin-top:12px; }
  .limit-actions .btn { flex:1; padding:11px 10px; font-size:14px; }
  .tf-row { display:flex; gap:8px; margin-bottom:10px; flex-shrink:0; }
  .tf-btn { flex:1; background:#0f172a; border:1px solid var(--border); color:var(--muted); border-radius:8px; padding:9px 0; font-family:"SF Mono",Menlo,monospace; font-size:13px; font-weight:800; cursor:pointer; }
  .tf-btn.active { background:#0284c7; border-color:var(--sky); color:white; }
  .rose-canvas { position:relative; display:flex; justify-content:center; align-items:center; background:#0f172a; border:1px solid var(--border); border-radius:10px; overflow:hidden; margin-bottom:8px; }
  .rose-box-sq { aspect-ratio:1 / 1; width:100%; max-height:46vh; margin:0 auto 8px; }
  #wxCanvas { position:absolute; inset:0; width:100%; height:100%; display:block; pointer-events:none; }
  #roseSvg { position:relative; z-index:2; width:100%; height:100%; display:block; }
  .radar-ts-badge { position:absolute; bottom:6px; left:8px; z-index:3; background:rgba(15,23,42,0.78); border:1px solid rgba(71,85,105,0.6); border-radius:4px; padding:2px 6px; font-size:9.5px; color:#cbd5e1; pointer-events:none; }
  .rose-legend { display:flex; justify-content:space-between; gap:4px; font-size:11px; color:#cbd5e1; margin-bottom:6px; flex-shrink:0; }
  .leg-item { display:flex; align-items:center; gap:4px; }
  .leg-dot { width:9px; height:9px; border-radius:2px; display:inline-block; }
  .rose-stats { display: flex; justify-content: space-between; align-items: center; gap: 2px; background: #0f172a; border-radius: 8px; padding: 8px 6px; font-size: clamp(11px, 3.1vw, 13.5px); color: var(--sky); font-weight: 800; white-space: nowrap; flex-shrink: 0; overflow: hidden; }
  .quick-links { display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:16px; }
  .qlink { display:block; text-align:center; text-decoration:none; background:#334155; color:white; padding:11px 8px; border-radius:8px; font-weight:700; font-size:0.93em; }
  .feed-card { background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-size:0.84em; line-height:1.45; overflow-wrap:anywhere; }
  .feed-hdr { color:var(--sky); font-weight:800; font-size:0.95em; margin-bottom:4px; }
  .flt-cat { display:inline-block; padding:1px 6px; border-radius:4px; font-size:0.82em; font-weight:800; margin-left:6px; letter-spacing:0.4px; }
  .wx-age { display:inline-block; padding:2px 7px; border-radius:4px; font-size:0.78em; font-weight:800; margin-left:6px; letter-spacing:0.3px; }
  .age-ok { background:rgba(74,222,128,0.14); color:#4ade80; border:1px solid rgba(74,222,128,0.35); }
  .age-warn { background:rgba(250,204,21,0.18); color:#facc15; border:1px solid rgba(250,204,21,0.45); }
  .age-old { background:rgba(248,113,113,0.22); color:#f87171; border:1px solid rgba(248,113,113,0.55); }
  .feed-card.has-stale { border-color: rgba(248, 113, 113, 0.55); }
  .stale-txt { opacity: 0.72; }
  .cat-VFR { background:rgba(74,222,128,0.18); color:#4ade80; border:1px solid rgba(74,222,128,0.45); }
  .cat-MVFR { background:rgba(56,189,248,0.18); color:#38bdf8; border:1px solid rgba(56,189,248,0.45); }
  .cat-IFR { background:rgba(248,113,113,0.2); color:#f87171; border:1px solid rgba(248,113,113,0.5); }
  .cat-LIFR { background:rgba(232,121,249,0.2); color:#e879f9; border:1px solid rgba(232,121,249,0.5); }
  .flt-cat { display:inline-block; padding:2px 8px; border-radius:5px; font-size:0.84em; font-weight:800; margin-left:6px; letter-spacing:0.4px; cursor:pointer; }
  .flt-cat:active { transform:scale(0.95); }
  .cat-row { display:flex; align-items:center; gap:12px; background:#0f172a; border:1px solid var(--border); border-radius:10px; padding:12px 14px; }
  .cat-row.active-cat { border:2px solid var(--sky); background:rgba(56,189,248,0.1); box-shadow:0 0 14px rgba(56,189,248,0.18); }
  .cat-pill { min-width:54px; text-align:center; padding:5px 0; border-radius:6px; font-weight:800; font-size:13px; letter-spacing:0.5px; flex-shrink:0; }
  .cat-vals { font-weight:800; font-size:14px; color:#f8fafc; }
  .cat-sub { font-size:12px; color:var(--muted); margin-top:2px; }
  .lbl { color:var(--muted); font-weight:700; }
  .snowtam { color:#fde047; margin-top:4px; }
</style></head><body>
  <div class="topbar">
    <div class="brand-col">
      <div class="title">AS_ICE</div>
      <button class="mode-btn" id="modeBtn" onclick="toggleAircraftMode()" title="Switch Crosswind Limits">GA</button>
      <button class="info-btn" onclick="openInfoModal()" title="Info & Custom Limits" aria-label="Info and custom limits">?</button>
    </div>
    <div class="status" id="status">Loading...</div>
    <div class="right-tools">
      <button class="calc-btn" onclick="openCalcModal()" title="Flight Calculator">CALC</button>
      <div class="tool-divider"></div>
      <div class="zoom-grp">
        <button class="btn" onclick="changeZoom(-0.1)">A-</button>
        <button class="btn" onclick="changeZoom(0.1)">A+</button>
      </div>
    </div>
  </div>

  <div class="route-row">
    <div class="field-grp">
      <label class="field-lbl" for="depInp">DEP</label>
      <input id="depInp" value="BIKF" maxlength="4" />
    </div>
    <div class="field-grp">
      <label class="field-lbl" for="destInp">DEST</label>
      <input id="destInp" value="BIRK" maxlength="4" />
    </div>
    <div class="field-grp">
      <label class="field-lbl" for="altInp">ALT</label>
      <input id="altInp" value="BIAR" placeholder="----" maxlength="4" />
    </div>
    <div class="field-grp">
      <label class="field-lbl" for="alt2Inp">ALT 2</label>
      <input id="alt2Inp" value="BIEG" placeholder="----" maxlength="4" />
    </div>
    <button class="btn" onclick="safeLoadData()">Go</button>
  </div>
  <div class="sticky-hdr">
    <div class="fav-row" style="margin-bottom:6px;">
      <button class="fav-btn" id="qBtn0" onclick="selectSingleSlot(0)">BIKF</button>
      <button class="fav-btn" id="qBtn1" onclick="selectSingleSlot(1)">BIRK</button>
      <button class="fav-btn" id="qBtn2" onclick="selectSingleSlot(2)">BIAR</button>
      <button class="fav-btn" id="qBtn3" onclick="selectSingleSlot(3)">BIEG</button>
      <button class="fav-btn" id="qBtnAll" style="flex:0 0 46px;" onclick="toggleAllSlots()">ALL</button>
    </div>
    <div class="wind-row">
      <div class="wind-banner" id="windBanner" style="margin-bottom:0;">Fetching wind...</div>
      <div class="sticky-zoom" id="stickyZoom">
        <button class="btn" onclick="changeZoom(-0.1)">A-</button>
        <button class="btn" onclick="changeZoom(0.1)">A+</button>
      </div>
    </div>
  </div>

  <div class="rwy-grid" id="rwyGrid"></div>
  <div class="quick-links" id="quickLinks"></div>
  <div id="feedArea"></div>
  <div class="disclaimer" style="margin-top:14px; margin-bottom:0;">
    <strong>FOR SITUATIONAL AWARENESS &amp; TRAINING ONLY.</strong> Not certified for operational flight planning. Always verify official weather, NOTAMs, and runway conditions via <a href="https://flugplan.is" target="_top">Flugplan.is</a> and Isavia before flight.
  </div>

  <div class="rose-backdrop" id="roseModal" onclick="if(event.target===this) closeWindRose()">
    <div class="rose-modal wide-box">
      <div class="rose-hdr">
        <div>
          <div class="rose-title" id="roseTitle">BIKF — WIND ROSE</div>
          <div class="rose-sub" id="roseSub">Loading wind history...</div>
        </div>
        <div class="rose-hdr-btns">
          <button type="button" class="layer-pill on" id="btnHdgToggle" onclick="toggleHdgUpMode()">HDG</button>
          <button type="button" class="layer-pill on" id="btnRadarToggle" onclick="toggleRadarLayer()">RDR</button>
          <button type="button" class="layer-pill on" id="btnWxToggle" onclick="toggleWxLayer()">WX</button>
          <button class="rose-close" onclick="closeWindRose()" aria-label="Close">✕</button>
        </div>
      </div>
      <div class="tf-row">
        <button class="tf-btn" id="tf15" onclick="setRoseMins(15)">15M</button>
        <button class="tf-btn" id="tf30" onclick="setRoseMins(30)">30M</button>
        <button class="tf-btn active" id="tf60" onclick="setRoseMins(60)">60M</button>
      </div>
      <div class="rose-canvas rose-box-sq" id="roseBoxContainer">
        <canvas id="wxCanvas"></canvas>
        <svg id="roseSvg" viewBox="-130 -130 260 260"></svg>
        <div class="radar-ts-badge" id="radarTsBadge">RDR: --:--Z</div>
      </div>
      <div class="rose-legend">
        <span class="leg-item"><i class="leg-dot" style="background:#38bdf8"></i>&lt;10kt</span>
        <span class="leg-item"><i class="leg-dot" style="background:#4ade80"></i>10–19</span>
        <span class="leg-item"><i class="leg-dot" style="background:#facc15"></i>20–29</span>
        <span class="leg-item"><i class="leg-dot" style="background:#f87171"></i>30+kt</span>
      </div>
      <div class="rose-canvas" style="padding:6px 8px; margin-bottom:8px;">
        <svg id="sparkSvg" width="100%" height="62" viewBox="0 0 320 62" preserveAspectRatio="none"></svg>
      </div>
      <div class="rose-stats" id="roseStats">
        <span>PREV: --</span>
        <span>MAX: --</span>
        <span>OBS: 0</span>
      </div>
    </div>
  </div>

  <div class="rose-backdrop" id="catModal" onclick="if(event.target===this) closeCatModal()">
    <div class="rose-modal">
      <div class="rose-hdr">
        <div>
          <div class="rose-title">FLIGHT CATEGORIES</div>
          <div class="rose-sub">CEILING &amp; VISIBILITY THRESHOLDS</div>
        </div>
        <button class="rose-close" onclick="closeCatModal()" aria-label="Close">✕</button>
      </div>
      <div style="display:flex; flex-direction:column; gap:10px; flex:1; justify-content:center;">
        <div class="cat-row" id="catRowVFR">
          <span class="cat-pill cat-VFR">VFR</span>
          <div><div class="cat-vals">&gt; 3,000 ft AGL • &gt; 5 SM (8 km)</div><div class="cat-sub">Visual Flight Rules</div></div>
        </div>
        <div class="cat-row" id="catRowMVFR">
          <span class="cat-pill cat-MVFR">MVFR</span>
          <div><div class="cat-vals">1,000–3,000 ft • 3–5 SM (5–8 km)</div><div class="cat-sub">Marginal Visual Flight Rules</div></div>
        </div>
        <div class="cat-row" id="catRowIFR">
          <span class="cat-pill cat-IFR">IFR</span>
          <div><div class="cat-vals">500–999 ft • 1–3 SM (1.6–5 km)</div><div class="cat-sub">Instrument Flight Rules</div></div>
        </div>
        <div class="cat-row" id="catRowLIFR">
          <span class="cat-pill cat-LIFR">LIFR</span>
          <div><div class="cat-vals">&lt; 500 ft • &lt; 1 SM (&lt; 1.6 km)</div><div class="cat-sub">Low Instrument Flight Rules</div></div>
        </div>
      </div>
      <div class="ap-sec" style="margin-bottom:0; margin-top:10px; font-size:12px; line-height:1.45; color:#cbd5e1;">
        <strong style="color:var(--sky);">RULE:</strong> Worst factor wins (ceiling or visibility). ICAO/Iceland METARs report visibility in meters (e.g., <code style="color:#f8fafc;">9999</code> = ≥10 km).
      </div>
    </div>
  </div>

  <div class="rose-backdrop" id="infoModal" onclick="if(event.target===this) closeInfoModal()">
    <div class="rose-modal">
      <div class="rose-hdr">
        <div>
          <div class="rose-title">DISPATCH GUIDE &amp; LIMITS</div>
          <div class="rose-sub">MODES • BADGES • PERSONAL MINIMUMS</div>
        </div>
        <button class="rose-close" onclick="closeInfoModal()" aria-label="Close">✕</button>
      </div>
      <div class="info-list">
        <div><strong style="color:var(--sky)">GA / COMM / CUST:</strong> Tap mode button to switch XW limits (GA: &gt;15/20kt, COMM: &gt;25/35kt, or custom).</div>
        <div><strong style="color:var(--amber)">RWYCC Braking:</strong> Code <strong>3</strong> triggers Amber caution; <strong>≤ 2</strong> triggers Red warning in all modes.</div>
        <div><strong style="color:var(--sky)">Wind Dial:</strong> Tap the circular wind arrow on any runway card for 15/30/60-min wind rose &amp; gust history.</div>
        <div><strong style="color:#f8fafc">Card Footer (MORE ↗):</strong> Tap the lower half of any card for all frequencies, runway lengths, and UTC twilight times.</div>
      </div>
      <div class="limit-box">
        <div class="field-lbl" style="color:var(--sky); position:static; margin-bottom:4px;">CUSTOM CROSSWIND LIMITS (KT)</div>
        <div class="limit-row">
          <div class="field-grp">
            <label class="field-lbl" for="custCautionInp">CAUTION (&gt; KT)</label>
            <input id="custCautionInp" type="number" min="5" max="50" placeholder="15" />
          </div>
          <div class="field-grp">
            <label class="field-lbl" for="custMaxInp">MAX LIMIT (&gt; KT)</label>
            <input id="custMaxInp" type="number" min="5" max="60" placeholder="20" />
          </div>
        </div>
        <div class="limit-actions">
          <button class="btn" onclick="saveCustomLimits()">Save Custom</button>
          <button class="btn" style="background:#334155;" onclick="resetCustomLimits()">Reset Default</button>
        </div>
      </div>
    </div>
  </div>

  <div class="rose-backdrop" id="calcModal" onclick="if(event.target===this) closeCalcModal()">
    <div class="rose-modal">
      <div class="rose-hdr">
        <div>
          <div class="rose-title" id="calcTitle">FLIGHT CALCULATOR</div>
          <div class="rose-sub" id="calcSub">AUTO-FILLED FROM ACTIVE AIRPORT</div>
        </div>
        <button class="rose-close" onclick="closeCalcModal()" aria-label="Close">✕</button>
      </div>
      <div class="tf-row">
        <button class="tf-btn active" id="cTabPerf" onclick="setCalcTab('PERF')">PERF</button>
        <button class="tf-btn" id="cTabWind" onclick="setCalcTab('WIND')">WIND / TOD</button>
        <button class="tf-btn" id="cTabFuel" onclick="setCalcTab('FUEL')">FUEL</button>
        <button class="tf-btn" id="cTabTime" onclick="setCalcTab('TIME')">TIME</button>
      </div>

      <div id="calcPanePerf" style="flex:1; display:flex; flex-direction:column; justify-content:space-between;">
        <div>
          <div class="limit-row" style="margin-top:0; margin-bottom:10px;">
            <div class="field-grp">
              <label class="field-lbl" for="cElevInp">ELEV (FT)</label>
              <input class="calc-inp" id="cElevInp" type="number" oninput="updatePerfCalc()" />
            </div>
            <div class="field-grp">
              <label class="field-lbl" for="cQnhInp">QNH (HPA)</label>
              <input class="calc-inp" id="cQnhInp" type="number" oninput="updatePerfCalc()" />
            </div>
          </div>
          <div class="limit-row" style="margin-top:0; margin-bottom:10px;">
            <div class="field-grp">
              <label class="field-lbl" for="cTempInp">TEMP (°C)</label>
              <input class="calc-inp" id="cTempInp" type="number" step="0.5" oninput="updatePerfCalc()" />
            </div>
            <div class="field-grp">
              <label class="field-lbl" for="cDewpInp">DEWP (°C)</label>
              <input class="calc-inp" id="cDewpInp" type="number" step="0.5" oninput="updatePerfCalc()" />
            </div>
          </div>
        </div>
        <div class="ap-sec" style="margin-bottom:0;">
          <div class="calc-res"><span class="lbl">PRESSURE ALTITUDE:</span><strong id="cResPa" style="color:var(--sky)">--</strong></div>
          <div class="calc-res"><span class="lbl">DENSITY ALTITUDE:</span><strong id="cResDa" style="color:var(--green)">--</strong></div>
          <div class="calc-res"><span class="lbl">EST. CLOUD BASE (AGL):</span><strong id="cResCloud">--</strong></div>
          <div class="calc-res"><span class="lbl">EST. FREEZING LEVEL:</span><strong id="cResFrz">--</strong></div>
        </div>
      </div>

      <div id="calcPaneWind" style="display:none; flex:1; flex-direction:column; justify-content:space-between;">
        <div>
          <div class="limit-row" style="margin-top:0; margin-bottom:10px;">
            <div class="field-grp">
              <label class="field-lbl" for="cCrsInp">COURSE (°)</label>
              <input class="calc-inp" id="cCrsInp" type="number" value="010" oninput="updateWindTodCalc()" />
            </div>
            <div class="field-grp">
              <label class="field-lbl" for="cTasInp">TAS (KT)</label>
              <input class="calc-inp" id="cTasInp" type="number" value="110" oninput="updateWindTodCalc()" />
            </div>
          </div>
          <div class="limit-row" style="margin-top:0; margin-bottom:10px;">
            <div class="field-grp">
              <label class="field-lbl" for="cWdirInp">WIND DIR (°)</label>
              <input class="calc-inp" id="cWdirInp" type="number" oninput="updateWindTodCalc()" />
            </div>
            <div class="field-grp">
              <label class="field-lbl" for="cWspdInp">WIND SPD (KT)</label>
              <input class="calc-inp" id="cWspdInp" type="number" oninput="updateWindTodCalc()" />
            </div>
          </div>
          <div class="ap-sec" style="margin-bottom:10px;">
            <div class="calc-res"><span class="lbl">HEADING / WCA:</span><strong id="cResHdg" style="color:var(--sky)">--</strong></div>
            <div class="calc-res"><span class="lbl">GROUNDSPEED:</span><strong id="cResGs" style="color:var(--green)">--</strong></div>
          </div>
          <div class="limit-row" style="margin-top:0; margin-bottom:10px;">
            <div class="field-grp">
              <label class="field-lbl" for="cAltLossInp">ALT TO LOSE (FT)</label>
              <input class="calc-inp" id="cAltLossInp" type="number" value="5000" step="500" oninput="updateWindTodCalc()" />
            </div>
          </div>
        </div>
        <div class="ap-sec" style="margin-bottom:0;">
          <div class="calc-res"><span class="lbl">3° TOD DISTANCE:</span><strong id="cResTod" style="color:var(--sky)">--</strong></div>
          <div class="calc-res"><span class="lbl">3° DESCENT RATE:</span><strong id="cResFpm">--</strong></div>
        </div>
      </div>

      <div id="calcPaneFuel" style="display:none; flex:1; flex-direction:column; justify-content:space-between;">
        <div>
          <div class="tf-row" style="margin-bottom:10px;">
            <button type="button" class="tf-btn active" id="cFuelAvgas" onclick="setFuelType('AVGAS')">100LL AVGAS</button>
            <button type="button" class="tf-btn" id="cFuelJet" onclick="setFuelType('JETA1')">JET-A1</button>
          </div>
          <div style="margin-bottom:10px;">
            <div class="limit-row" style="margin-top:0; margin-bottom:5px;">
              <div class="field-grp">
                <label class="field-lbl" id="cFuelAmtLbl" for="cFuelAmtInp">FUEL ON BOARD (LITERS)</label>
                <input class="calc-inp" id="cFuelAmtInp" type="number" step="any" value="150" oninput="updateFuelResults()" />
              </div>
            </div>
            <div class="tf-row" style="margin-bottom:4px; gap:6px;">
              <button type="button" class="tf-btn active" id="cFuelUnitL" style="padding:6px 0; font-size:11.5px;" onclick="setFuelAmtUnit('L')">LITERS</button>
              <button type="button" class="tf-btn" id="cFuelUnitUS" style="padding:6px 0; font-size:11.5px;" onclick="setFuelAmtUnit('US')">US GAL</button>
              <button type="button" class="tf-btn" id="cFuelUnitUK" style="padding:6px 0; font-size:11.5px;" onclick="setFuelAmtUnit('UK')">UK GAL</button>
            </div>
            <div id="cFuelConvStrip" style="text-align:center; font-size:11.5px; color:var(--sky); background:#0f172a; border:1px solid var(--border); border-radius:6px; padding:5px 8px;">
              150.0 L &nbsp;•&nbsp; 39.6 US GAL &nbsp;•&nbsp; 33.0 UK GAL
            </div>
          </div>
          <div style="margin-bottom:10px;">
            <div class="limit-row" style="margin-top:0; margin-bottom:5px;">
              <div class="field-grp">
                <label class="field-lbl" id="cBurnLbl" for="cBurnInp">FUEL BURN (L/HR)</label>
                <input class="calc-inp" id="cBurnInp" type="number" step="any" value="32" oninput="updateFuelResults()" />
              </div>
            </div>
            <div class="tf-row" style="margin-bottom:0; gap:6px;">
              <button type="button" class="tf-btn active" id="cBurnUnitL" style="padding:6px 0; font-size:11.5px;" onclick="setFuelBurnUnit('L')">L / HR</button>
              <button type="button" class="tf-btn" id="cBurnUnitUS" style="padding:6px 0; font-size:11.5px;" onclick="setFuelBurnUnit('US')">US GPH</button>
              <button type="button" class="tf-btn" id="cBurnUnitUK" style="padding:6px 0; font-size:11.5px;" onclick="setFuelBurnUnit('UK')">UK GPH</button>
            </div>
          </div>
        </div>
        <div class="ap-sec" style="margin-bottom:0;">
          <div class="calc-res"><span class="lbl">FUEL WEIGHT:</span><strong id="cResWt" style="color:var(--sky)">--</strong></div>
          <div class="calc-res"><span class="lbl">TOTAL ENDURANCE:</span><strong id="cResEnd" style="color:var(--green)">--</strong></div>
          <div class="calc-res"><span class="lbl">WITH 45M RESERVE:</span><strong id="cResRes">--</strong></div>
        </div>
      </div>

      <div id="calcPaneTime" style="display:none; flex:1; flex-direction:column; justify-content:space-between;">
        <div>
          <div class="limit-row" style="margin-top:0; margin-bottom:6px; gap:6px;">
            <div class="field-grp" style="flex:1; min-width:0;">
              <label class="field-lbl" for="cTimeInp">MINS OR H.MM (E.G. 45+35+1.20)</label>
              <input class="calc-inp" id="cTimeInp" type="text" inputmode="decimal" autocomplete="off" placeholder="45+35+65" style="text-align:left; padding-left:10px;" onkeydown="if(event.key==='Enter'){event.preventDefault();addLogbookTime();}" />
            </div>
            <button type="button" class="btn" style="height:50px; padding:0 14px; font-size:15px; flex-shrink:0;" onclick="addLogbookTime()">+ ADD</button>
          </div>
          <div style="display:flex; gap:6px; margin-bottom:6px;">
            <button type="button" class="tf-btn" style="padding:7px 0; font-size:15px; color:var(--sky);" onclick="insertTimeChar('+')">+</button>
            <button type="button" class="tf-btn" style="padding:7px 0; font-size:15px; color:var(--amber);" onclick="insertTimeChar('-')">−</button>
            <button type="button" class="tf-btn" style="padding:7px 0; font-size:15px;" onclick="insertTimeChar(':')">:</button>
            <button type="button" class="tf-btn" style="padding:7px 0; font-size:11px;" onclick="undoLogbookTime()">UNDO</button>
            <button type="button" class="tf-btn" style="padding:7px 0; font-size:11px; color:var(--red);" onclick="clearLogbookTime()">CLEAR</button>
          </div>
          <div id="cTimeTape" style="background:#0f172a; border:1px solid var(--border); border-radius:8px; padding:8px 10px; height:105px; overflow-y:auto; overflow-x:hidden; overflow-wrap:break-word; word-break:break-word; line-height:1.4; font-size:12.5px; color:#cbd5e1; margin-bottom:8px;">
            <span style="color:var(--muted);">Tape empty — type e.g. 45+35+65<br>and press Enter</span>
          </div>
        </div>
        <div class="ap-sec" style="margin-bottom:0;">
          <div class="calc-res"><span class="lbl">TOTAL TIME (HH:MM):</span><strong id="cResTimeHm" style="color:var(--green); font-size:17px;">0:00</strong></div>
          <div class="calc-res"><span class="lbl">DECIMAL HOURS:</span><strong id="cResTimeDec" style="color:var(--sky)">0.00 hrs</strong></div>
          <div class="calc-res"><span class="lbl">ENTRIES COUNTED:</span><strong id="cResTimeCnt">0</strong></div>
        </div>
      </div>
    </div>
  </div>

  <div class="rose-backdrop" id="rwyZoomModal" onclick="if(event.target===this) closeRwyZoom()">
    <div class="rwy-zoom-wrap">
      <button class="rwy-zoom-close" onclick="closeRwyZoom()" aria-label="Close">✕</button>
      <div id="rwyZoomSlot"></div>
    </div>
  </div>

  <div class="rose-backdrop" id="apModal" onclick="if(event.target===this) closeApModal()">
    <div class="rose-modal">
      <div class="rose-hdr">
        <div>
          <div class="rose-title" id="apModalTitle">BIRK — REYKJAVIK</div>
          <div class="rose-sub" id="apModalSub">ELEV 48 FT • 64.13°N 021.94°W</div>
        </div>
        <button class="rose-close" onclick="closeApModal()" aria-label="Close">✕</button>
      </div>
      <div class="ap-scroll">
        <div class="ap-sec">
          <div class="ap-sec-hdr">DAYLIGHT &amp; CIVIL TWILIGHT (UTC TODAY)</div>
          <div class="ap-grid" id="apSolarGrid"></div>
        </div>
        <div class="ap-sec">
          <div class="ap-sec-hdr">FREQUENCIES</div>
          <div class="ap-grid" id="apFreqGrid"></div>
        </div>
        <div class="ap-sec" style="margin-bottom:0;">
          <div class="ap-sec-hdr">RUNWAYS &amp; DIMENSIONS</div>
          <div id="apRwyList"></div>
        </div>
      </div>
    </div>
  </div>
  <script>
  let state = {
    viewMode: "SINGLE",
    activeSlot: 1,
    aircraftMode: localStorage.getItem("iceland_dsp_mode") || "GA",
    data: null,
    countdown: 15,
    isFetching: false,
    zoom: parseFloat(localStorage.getItem("iceland_dsp_zoom") || "1.0"),
    localWindHist: {},
    roseCtx: { icao: "", rwyName: "", hdg: 0, mins: 60 },
    calcFuelType: localStorage.getItem("iceland_dsp_fuel_type") || "AVGAS",
    calcFuelAmtUnit: localStorage.getItem("iceland_dsp_fuel_amt_unit") || "L",
    calcFuelBurnUnit: localStorage.getItem("iceland_dsp_fuel_burn_unit") || "L",
    zoomCtx: null
  };

  try {
    const savedHist = localStorage.getItem("iceland_dsp_windhist");
    if (savedHist) state.localWindHist = JSON.parse(savedHist);
  } catch (e) {}

  function recordLocalWind(data) {
    if (!data || !data.awos_map) return;
    const now = Date.now();
    const cutoff = now - 65 * 60 * 1000;
    Object.entries(data.awos_map).forEach(([icao, info]) => {
      if (!state.localWindHist[icao]) state.localWindHist[icao] = {};
      const buckets = { DEFAULT: info.default, ...(info.runways || {}) };
      Object.entries(buckets).forEach(([k, sensor]) => {
        if (!sensor) return;
        const arr = state.localWindHist[icao][k] || [];
        if (!arr.length || (now - arr[arr.length - 1].ts) >= 12000) {
          arr.push({ ts: now, wdir: sensor.wdir, wspd: sensor.wspd || 0, wgst: sensor.wgst || null });
        }
        state.localWindHist[icao][k] = arr.filter(s => s.ts >= cutoff);
      });
    });
    try { localStorage.setItem("iceland_dsp_windhist", JSON.stringify(state.localWindHist)); } catch (e) {}
  }

  function applyZoom() {
    document.body.style.fontSize = (15 * state.zoom) + "px";
    try { localStorage.setItem("iceland_dsp_zoom", String(state.zoom)); } catch (e) {}
  }
  function changeZoom(delta) {
    state.zoom = Math.min(1.35, Math.max(0.8, Math.round((state.zoom + delta) * 10) / 10));
    applyZoom();
  }
  applyZoom();

  function updateModeBtn() {
    const btn = document.getElementById("modeBtn");
    if (!btn) return;
    const custMax = parseInt(localStorage.getItem("iceland_dsp_cust_max") || "", 10);
    if (state.aircraftMode === "CUST" && !isNaN(custMax)) {
      btn.textContent = `CUST ${custMax}kt`;
      btn.classList.add("comm");
    } else {
      btn.textContent = state.aircraftMode;
      btn.classList.toggle("comm", state.aircraftMode === "COMM");
    }
  }

  function toggleAircraftMode() {
    const hasCustom = !isNaN(parseInt(localStorage.getItem("iceland_dsp_cust_max") || "", 10));
    if (state.aircraftMode === "GA") {
      state.aircraftMode = "COMM";
    } else if (state.aircraftMode === "COMM" && hasCustom) {
      state.aircraftMode = "CUST";
    } else {
      state.aircraftMode = "GA";
    }
    try { localStorage.setItem("iceland_dsp_mode", state.aircraftMode); } catch (e) {}
    updateModeBtn();
    render();
  }
  updateModeBtn();

  function getCrosswindLimits() {
    if (state.aircraftMode === "CUST") {
      const c = parseInt(localStorage.getItem("iceland_dsp_cust_caution") || "15", 10);
      const m = parseInt(localStorage.getItem("iceland_dsp_cust_max") || "20", 10);
      if (!isNaN(c) && !isNaN(m)) return { cautionXw: c, maxXw: m };
    }
    return state.aircraftMode === "COMM"
      ? { cautionXw: 25, maxXw: 35 }
      : { cautionXw: 15, maxXw: 20 };
  }

  let modalHistoryPushed = false;
  let rootGuardArmed = false;

  function armRootHistoryGuard() {
    if (rootGuardArmed) return;
    rootGuardArmed = true;
    try {
      history.replaceState({ rootGuard: true }, "");
      history.pushState({ rootGuard: true, mainScreen: true }, "");
    } catch (e) {}
  }

  ["pointerdown", "touchstart", "click", "keydown"].forEach(evt => {
    window.addEventListener(evt, armRootHistoryGuard, { once: true, capture: true, passive: true });
  });

  function pushModalHistory() {
    armRootHistoryGuard();
    if (!modalHistoryPushed) {
      history.pushState({ modalOpen: true }, "");
      modalHistoryPushed = true;
    }
  }

  function popModalHistory() {
    if (modalHistoryPushed) {
      modalHistoryPushed = false;
      history.back();
    }
  }

  function hideAllModalsOnly() {
    ["roseModal", "infoModal", "apModal", "calcModal", "rwyZoomModal", "catModal"].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.classList.remove("open");
    });
    state.zoomCtx = null;
    if (wxAnimState.rafId) {
      cancelAnimationFrame(wxAnimState.rafId);
      wxAnimState.rafId = null;
    }
  }

  window.addEventListener("popstate", () => {
    if (modalHistoryPushed) {
      modalHistoryPushed = false;
      hideAllModalsOnly();
    } else if (rootGuardArmed) {
      hideAllModalsOnly();
      try {
        history.pushState({ rootGuard: true, mainScreen: true }, "");
      } catch (e) {}
    }
  });

  function openInfoModal() {
    const { cautionXw, maxXw } = getCrosswindLimits();
    document.getElementById("custCautionInp").value = cautionXw;
    document.getElementById("custMaxInp").value = maxXw;
    document.getElementById("infoModal").classList.add("open");
    pushModalHistory();
  }

  function closeInfoModal() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function openCatModal(cat) {
    ["VFR", "MVFR", "IFR", "LIFR"].forEach(c => {
      const row = document.getElementById("catRow" + c);
      if (row) row.classList.toggle("active-cat", c === cat);
    });
    document.getElementById("catModal").classList.add("open");
    pushModalHistory();
  }

  function closeCatModal() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function renderZoomedRunway() {
    if (!state.zoomCtx || !state.data) return;
    const { icao, rwyName, hdg } = state.zoomCtx;
    const slot = document.getElementById("rwyZoomSlot");
    if (!slot) return;
    slot.innerHTML = "";
    const ev = evaluateRunway(icao, rwyName, hdg);
    slot.appendChild(buildRunwayCard(ev, state.viewMode === "ALL"));
  }

  function openRwyZoom(icao, rwyName, hdg, evObj) {
    if (evObj) evObj.stopPropagation();
    if (!state.data) return;
    state.zoomCtx = { icao, rwyName, hdg };
    renderZoomedRunway();
    document.getElementById("rwyZoomModal").classList.add("open");
    pushModalHistory();
  }

  function closeRwyZoom() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function openCalcModal() {
    const d = state.data || {};
    const slots = getSlotCodes();
    const icao = slots[state.activeSlot] || d.dest || "BIRK";
    const info = (d.airport_info || {})[icao] || {};
    const metar = (d.metar_map || {})[icao] || {};
    const awos = (d.awos_map || {})[icao] || {};
    const base = awos.default || Object.values(awos.runways || {})[0] || {};

    const elev = info.elev_ft != null ? info.elev_ft : (metar.elev != null ? Math.round(metar.elev * 3.28084) : 0);
    const qnh = metar.altim != null ? Math.round(metar.altim) : 1013;
    const temp = base.tempAir != null ? base.tempAir : (metar.temp != null ? metar.temp : 15);
    const dewp = metar.dewp != null ? metar.dewp : (temp - 5);
    const wdir = typeof base.wdir === "number" ? base.wdir : (typeof metar.wdir === "number" ? metar.wdir : 0);
    const wspd = base.wspd != null ? base.wspd : (metar.wspd || 0);

    document.getElementById("calcTitle").textContent = `CALC — ${icao}`;
    document.getElementById("calcSub").textContent = `AUTO-FILLED FROM ${icao} LIVE WX`;
    document.getElementById("cElevInp").value = elev;
    document.getElementById("cQnhInp").value = qnh;
    document.getElementById("cTempInp").value = temp;
    document.getElementById("cDewpInp").value = dewp;
    document.getElementById("cWdirInp").value = wdir;
    document.getElementById("cWspdInp").value = wspd;

    updatePerfCalc();
    updateWindTodCalc();
    updateFuelResults();
    document.getElementById("calcModal").classList.add("open");
    pushModalHistory();
    setFuelType(state.calcFuelType);
    setFuelAmtUnit(state.calcFuelAmtUnit);
    setFuelBurnUnit(state.calcFuelBurnUnit);
  }

  function closeCalcModal() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function updatePerfCalc() {
    const elev = parseFloat(document.getElementById("cElevInp").value) || 0;
    const qnh = parseFloat(document.getElementById("cQnhInp").value) || 1013;
    const temp = parseFloat(document.getElementById("cTempInp").value);
    const dewp = parseFloat(document.getElementById("cDewpInp").value);

    const pa = Math.round(elev + (1013 - qnh) * 27);
    const isaTemp = 15 - (pa / 1000) * 1.98;
    const da = !isNaN(temp) ? Math.round(pa + 120 * (temp - isaTemp)) : pa;

    document.getElementById("cResPa").textContent = `${pa.toLocaleString()} FT`;
    document.getElementById("cResDa").textContent = `${da.toLocaleString()} FT`;

    if (!isNaN(temp) && !isNaN(dewp)) {
      const spread = Math.max(0, temp - dewp);
      const cb = Math.round(spread * 400);
      document.getElementById("cResCloud").textContent = `~${cb.toLocaleString()} FT`;
    } else {
      document.getElementById("cResCloud").textContent = "--";
    }

    if (!isNaN(temp)) {
      const frz = temp <= 0 ? 0 : Math.round(elev + temp * 500);
      document.getElementById("cResFrz").textContent = temp <= 0 ? "SURFACE (≤ 0°C)" : `~${frz.toLocaleString()} FT MSL`;
    } else {
      document.getElementById("cResFrz").textContent = "--";
    }
  }

  function updateWindTodCalc() {
    const crs = parseFloat(document.getElementById("cCrsInp").value) || 0;
    const tas = parseFloat(document.getElementById("cTasInp").value) || 0;
    const wdir = parseFloat(document.getElementById("cWdirInp").value) || 0;
    const wspd = parseFloat(document.getElementById("cWspdInp").value) || 0;
    const altLoss = parseFloat(document.getElementById("cAltLossInp").value) || 0;

    let gs = tas;
    if (tas > 0 && wspd >= 0) {
      const windAngleRad = (wdir - crs) * Math.PI / 180;
      const sinWca = Math.max(-1, Math.min(1, (wspd / tas) * Math.sin(windAngleRad)));
      const wcaRad = Math.asin(sinWca);
      const wcaDeg = Math.round(wcaRad * 180 / Math.PI);
      const hdg = ((Math.round(crs + wcaDeg) % 360) + 360) % 360;
      gs = Math.max(1, Math.round(tas * Math.cos(wcaRad) - wspd * Math.cos(windAngleRad)));
      const wcaTxt = wcaDeg === 0 ? "0°" : (wcaDeg > 0 ? `+${wcaDeg}° R` : `${wcaDeg}° L`);
      document.getElementById("cResHdg").textContent = `${String(hdg).padStart(3, "0")}° (${wcaTxt})`;
      document.getElementById("cResGs").textContent = `${gs} KT`;
    } else {
      document.getElementById("cResHdg").textContent = "--";
      document.getElementById("cResGs").textContent = "--";
    }

    const todNm = (altLoss / 1000) * 3;
    const fpm = Math.round(gs * 5.3);
    document.getElementById("cResTod").textContent = `${todNm.toFixed(1)} NM`;
    document.getElementById("cResFpm").textContent = `${fpm} FPM`;
  }

  const FUEL_TO_LITERS = {
    L: 1,
    US: 3.785411784,
    UK: 4.54609
  };

  const FUEL_UNIT_NAMES = {
    L: { amt: "LITERS", burn: "L/HR" },
    US: { amt: "US GALLONS", burn: "US GAL/HR" },
    UK: { amt: "UK GALLONS", burn: "UK GAL/HR" }
  };

  function setFuelType(t) {
    state.calcFuelType = t;
    try { localStorage.setItem("iceland_dsp_fuel_type", t); } catch (e) {}
    document.getElementById("cFuelAvgas")?.classList.toggle("active", t === "AVGAS");
    document.getElementById("cFuelJet")?.classList.toggle("active", t === "JETA1");
    updateFuelResults();
  }

  function setFuelAmtUnit(newUnit) {
    const oldUnit = state.calcFuelAmtUnit;
    const inp = document.getElementById("cFuelAmtInp");
    const val = parseFloat(inp.value);

    if (oldUnit !== newUnit && !isNaN(val) && val > 0) {
      const liters = val * FUEL_TO_LITERS[oldUnit];
      const converted = liters / FUEL_TO_LITERS[newUnit];
      inp.value = newUnit === "L" ? Math.round(converted * 10) / 10 : converted.toFixed(1);
    }

    state.calcFuelAmtUnit = newUnit;
    try { localStorage.setItem("iceland_dsp_fuel_amt_unit", newUnit); } catch (e) {}
    ["L", "US", "UK"].forEach(u => {
      document.getElementById("cFuelUnit" + u)?.classList.toggle("active", u === newUnit);
    });
    const lbl = document.getElementById("cFuelAmtLbl");
    if (lbl) lbl.textContent = `FUEL ON BOARD (${FUEL_UNIT_NAMES[newUnit].amt})`;
    updateFuelResults();
  }

  function setFuelBurnUnit(newUnit) {
    const oldUnit = state.calcFuelBurnUnit;
    const inp = document.getElementById("cBurnInp");
    const val = parseFloat(inp.value);

    if (oldUnit !== newUnit && !isNaN(val) && val > 0) {
      const lph = val * FUEL_TO_LITERS[oldUnit];
      const converted = lph / FUEL_TO_LITERS[newUnit];
      inp.value = newUnit === "L" ? Math.round(converted * 10) / 10 : converted.toFixed(1);
    }

    state.calcFuelBurnUnit = newUnit;
    try { localStorage.setItem("iceland_dsp_fuel_burn_unit", newUnit); } catch (e) {}
    ["L", "US", "UK"].forEach(u => {
      document.getElementById("cBurnUnit" + u)?.classList.toggle("active", u === newUnit);
    });
    const lbl = document.getElementById("cBurnLbl");
    if (lbl) lbl.textContent = `FUEL BURN (${FUEL_UNIT_NAMES[newUnit].burn})`;
    updateFuelResults();
  }

  function fmtHours(hrs) {
    if (hrs <= 0) return "0h 00m";
    const totalMins = Math.floor(hrs * 60);
    return `${Math.floor(totalMins / 60)}h ${String(totalMins % 60).padStart(2, "0")}m`;
  }

  function updateFuelResults() {
    const rawAmt = parseFloat(document.getElementById("cFuelAmtInp")?.value) || 0;
    const rawBurn = parseFloat(document.getElementById("cBurnInp")?.value) || 0;

    const liters = rawAmt * FUEL_TO_LITERS[state.calcFuelAmtUnit];
    const burnLph = rawBurn * FUEL_TO_LITERS[state.calcFuelBurnUnit];

    const usGal = liters / FUEL_TO_LITERS.US;
    const ukGal = liters / FUEL_TO_LITERS.UK;
    const strip = document.getElementById("cFuelConvStrip");
    if (strip) {
      strip.innerHTML = `${liters.toFixed(1)} L &nbsp;•&nbsp; ${usGal.toFixed(1)} US GAL &nbsp;•&nbsp; ${ukGal.toFixed(1)} UK GAL`;
    }

    const kgPerL = state.calcFuelType === "JETA1" ? 0.80 : 0.72;
    const kg = Math.round(liters * kgPerL);
    const lbs = Math.round(kg * 2.20462);
    document.getElementById("cResWt").textContent = `${kg} kg / ${lbs} lbs`;

    if (burnLph > 0 && liters > 0) {
      const endHrs = liters / burnLph;
      const resHrs = Math.max(0, endHrs - 0.75);
      document.getElementById("cResEnd").textContent = fmtHours(endHrs);
      document.getElementById("cResRes").textContent = fmtHours(resHrs);
    } else {
      document.getElementById("cResEnd").textContent = "0h 00m";
      document.getElementById("cResRes").textContent = "0h 00m";
    }
  }

  function setCalcTab(tab) {
    ["Perf", "Wind", "Fuel", "Time"].forEach(t => {
      const btn = document.getElementById("cTab" + t);
      const pane = document.getElementById("calcPane" + t);
      const isMatch = tab === t.toUpperCase();
      if (btn) btn.classList.toggle("active", isMatch);
      if (pane) pane.style.display = isMatch ? "flex" : "none";
    });
    if (tab === "TIME") {
      renderLogbookTime();
      setTimeout(() => document.getElementById("cTimeInp")?.focus(), 50);
    }
  }

  let logbookEntries = [];
  try {
    const savedTime = localStorage.getItem("iceland_dsp_logtime");
    if (savedTime) logbookEntries = JSON.parse(savedTime);
  } catch (e) {}

  function parseTimeToken(tok) {
    const s = tok.trim();
    if (!s) return null;
    const sign = s.startsWith("-") ? -1 : 1;
    const clean = s.replace(/^[+-]/, "");
    if (!clean) return null;

    if (clean.includes(":") || clean.includes(".")) {
      const sep = clean.includes(":") ? ":" : ".";
      const [hStr, mStr = "0"] = clean.split(sep);
      const h = parseInt(hStr || "0", 10);
      const m = parseInt(mStr.padEnd(2, "0").slice(0, 2), 10);
      if (isNaN(h) || isNaN(m)) return null;
      return sign * (h * 60 + m);
    }
    const mins = parseInt(clean, 10);
    return isNaN(mins) ? null : sign * mins;
  }

  function formatMinsHm(totalMins) {
    const neg = totalMins < 0;
    const abs = Math.abs(Math.round(totalMins));
    const h = Math.floor(abs / 60);
    const m = abs % 60;
    return `${neg ? "-" : ""}${h}:${String(m).padStart(2, "0")}`;
  }

  function insertTimeChar(ch) {
    const inp = document.getElementById("cTimeInp");
    if (!inp) return;
    const start = inp.selectionStart ?? inp.value.length;
    const end = inp.selectionEnd ?? inp.value.length;
    inp.value = inp.value.slice(0, start) + ch + inp.value.slice(end);
    inp.focus();
    inp.setSelectionRange(start + 1, start + 1);
  }

  function addLogbookTime() {
    const inp = document.getElementById("cTimeInp");
    const raw = (inp.value || "").replace(/,/g, "+").trim();
    if (!raw) return;

    const tokens = raw.match(/[+-]?[^+-]+/g) || [];
    let added = false;
    tokens.forEach(tok => {
      const mins = parseTimeToken(tok);
      if (mins !== null && mins !== 0) {
        logbookEntries.push({ raw: tok.trim(), mins });
        added = true;
      }
    });

    if (added) {
      inp.value = "";
      try { localStorage.setItem("iceland_dsp_logtime", JSON.stringify(logbookEntries)); } catch (e) {}
      renderLogbookTime();
    }
  }

  function undoLogbookTime() {
    if (!logbookEntries.length) return;
    logbookEntries.pop();
    try { localStorage.setItem("iceland_dsp_logtime", JSON.stringify(logbookEntries)); } catch (e) {}
    renderLogbookTime();
  }

  function clearLogbookTime() {
    logbookEntries = [];
    try { localStorage.removeItem("iceland_dsp_logtime"); } catch (e) {}
    renderLogbookTime();
  }

  function renderLogbookTime() {
    const totalMins = logbookEntries.reduce((sum, e) => sum + e.mins, 0);
    document.getElementById("cResTimeHm").textContent = formatMinsHm(totalMins);
    document.getElementById("cResTimeDec").textContent = `${(totalMins / 60).toFixed(2)} hrs`;
    document.getElementById("cResTimeCnt").textContent = String(logbookEntries.length);

    const tape = document.getElementById("cTimeTape");
    if (!logbookEntries.length) {
      tape.innerHTML = `<span style="color:var(--muted);">Tape empty — type e.g. 45+35+65<br>and press Enter</span>`;
      return;
    }
    let running = 0;
    tape.innerHTML = logbookEntries.map((e, idx) => {
      running += e.mins;
      const sign = e.mins >= 0 ? "+" : "-";
      return `<div style="display:flex; justify-content:space-between; padding:2px 0; border-bottom:1px solid rgba(51,65,85,0.35);">
        <span>#${idx + 1}: <strong style="color:#f8fafc;">${sign}${formatMinsHm(Math.abs(e.mins))}</strong> <span style="color:var(--muted);">(${e.raw})</span></span>
        <span style="color:var(--sky);">= ${formatMinsHm(running)}</span>
      </div>`;
    }).join("");
    tape.scrollTop = tape.scrollHeight;
  }
  function calcSolarTimesUtc(lat, lon) {
    if (lat == null || lon == null) return null;
    const now = new Date();
    const start = Date.UTC(now.getUTCFullYear(), 0, 0);
    const doy = Math.floor((Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()) - start) / 86400000);
    const rad = Math.PI / 180;
    const gamma = (2 * Math.PI / 365) * (doy - 1);
    const eqtime = 229.18 * (0.000075 + 0.001868 * Math.cos(gamma) - 0.032077 * Math.sin(gamma) - 0.014615 * Math.cos(2 * gamma) - 0.040849 * Math.sin(2 * gamma));
    const decl = 0.006918 - 0.399912 * Math.cos(gamma) + 0.070257 * Math.sin(gamma) - 0.006758 * Math.cos(2 * gamma) + 0.000907 * Math.sin(2 * gamma) - 0.002697 * Math.cos(3 * gamma) + 0.00148 * Math.sin(3 * gamma);

    function eventUtc(zenithDeg, isRise) {
      const cosHa = (Math.cos(zenithDeg * rad) / (Math.cos(lat * rad) * Math.cos(decl))) - Math.tan(lat * rad) * Math.tan(decl);
      if (cosHa > 1) return "NONE";
      if (cosHa < -1) return "24HR";
      const haDeg = Math.acos(cosHa) / rad;
      const mins = 720 - 4 * (lon + (isRise ? haDeg : -haDeg)) - eqtime;
      const total = ((Math.round(mins) % 1440) + 1440) % 1440;
      const hh = String(Math.floor(total / 60)).padStart(2, "0");
      const mm = String(total % 60).padStart(2, "0");
      return `${hh}:${mm}Z`;
    }

    return {
      dawn: eventUtc(96, true),
      rise: eventUtc(90.833, true),
      set: eventUtc(90.833, false),
      dusk: eventUtc(96, false),
    };
  }
  function openRwyZoomFromApModal(icao, rwyName, hdg) {
    document.getElementById("apModal").classList.remove("open");
    state.zoomCtx = { icao, rwyName, hdg };
    renderZoomedRunway();
    document.getElementById("rwyZoomModal").classList.add("open");
  }
  function openApModal(icao) {
    document.getElementById("rwyZoomModal").classList.remove("open");
    state.zoomCtx = null;
    const d = state.data || {};
    const info = (d.airport_info || {})[icao] || {};
    const metar = (d.metar_map || {})[icao] || {};

    const name = info.name || metar.name || icao;
    const lat = info.lat != null ? info.lat : metar.lat;
    const lon = info.lon != null ? info.lon : metar.lon;
    const elevFt = info.elev_ft != null ? info.elev_ft : (metar.elev != null ? Math.round(metar.elev * 3.28084) : null);

    document.getElementById("apModalTitle").textContent = `${icao} — ${name.toUpperCase()}`;
    const coordStr = (lat != null && lon != null)
      ? `${Math.abs(lat).toFixed(2)}°${lat >= 0 ? "N" : "S"} ${Math.abs(lon).toFixed(2)}°${lon >= 0 ? "E" : "W"}`
      : "";
    document.getElementById("apModalSub").textContent = [elevFt != null ? `ELEV ${elevFt} FT` : "", coordStr].filter(Boolean).join(" • ") || "AIRPORT DETAILS";

    const solar = calcSolarTimesUtc(lat, lon);
    document.getElementById("apSolarGrid").innerHTML = solar
      ? `<div><span class="lbl">CIVIL DAWN:</span> <strong>${solar.dawn}</strong></div>
         <div><span class="lbl">SUNRISE:</span> <strong>${solar.rise}</strong></div>
         <div><span class="lbl">SUNSET:</span> <strong>${solar.set}</strong></div>
         <div><span class="lbl">CIVIL DUSK:</span> <strong>${solar.dusk}</strong></div>`
      : `<div style="color:var(--muted);">Coordinates unavailable</div>`;

    const freqs = info.freqs && info.freqs.length
      ? info.freqs
      : (((d.freq_cache || {})[icao]) ? [((d.freq_cache || {})[icao]).split(" ")] : []);
    document.getElementById("apFreqGrid").innerHTML = freqs.length
      ? freqs.map(([t, f]) => `<div><span class="lbl">${t}:</span> <strong>${f || ""}</strong></div>`).join("")
      : `<div style="color:var(--muted);">No frequencies listed</div>`;

    const cachedRwys = (d.runway_cache || {})[icao] || [];
    const rwys = info.rwys && info.rwys.length ? info.rwys : [];
    document.getElementById("apRwyList").innerHTML = rwys.length
      ? rwys.map(([rid, lm, wm, surf]) => {
          const dimTxt = (lm && wm) ? `${lm} × ${wm}m (${Math.round(lm * 3.28084)}ft)` : "";
          const ends = rid.split("/").map(e => `RWY ${e.trim()}`);
          const btns = ends.map(rName => {
            const found = cachedRwys.find(([name]) => name === rName);
            const hdg = found ? found[1] : (parseInt(rName.replace(/\D/g, ""), 10) * 10) % 360;
            return `<span class="rwy-more" style="cursor:pointer; margin-left:6px;" onclick="openRwyZoomFromApModal('${icao}','${rName}',${hdg})">${rName.replace("RWY ", "")} WX ↗</span>`;
          }).join("");
          return `<div class="ap-row" style="flex-wrap:wrap; gap:4px;"><div><strong>RWY ${rid}</strong> <span style="font-size:0.85em; color:var(--muted);">${dimTxt}${surf ? " • " + surf : ""}</span></div><div>${btns}</div></div>`;
        }).join("")
      : `<div style="font-size:11.5px; color:var(--muted);">Runway dimensions not cached for this field</div>`;

    document.getElementById("apModal").classList.add("open");
    pushModalHistory();
  }

  function closeApModal() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function saveCustomLimits() {
    const c = parseInt(document.getElementById("custCautionInp").value, 10);
    const m = parseInt(document.getElementById("custMaxInp").value, 10);
    if (isNaN(c) || isNaN(m) || c < 1 || m < c) return;
    try {
      localStorage.setItem("iceland_dsp_cust_caution", String(c));
      localStorage.setItem("iceland_dsp_cust_max", String(m));
      localStorage.setItem("iceland_dsp_mode", "CUST");
    } catch (e) {}
    state.aircraftMode = "CUST";
    updateModeBtn();
    closeInfoModal();
    render();
  }

  function resetCustomLimits() {
    try {
      localStorage.removeItem("iceland_dsp_cust_caution");
      localStorage.removeItem("iceland_dsp_cust_max");
      localStorage.setItem("iceland_dsp_mode", "GA");
    } catch (e) {}
    state.aircraftMode = "GA";
    updateModeBtn();
    closeInfoModal();
    render();
  }

  function getFavoredBadge(xw, rwyccMin) {
    const { cautionXw, maxXw } = getCrosswindLimits();
    if (xw > maxXw || rwyccMin <= 2) return { text: "LIMITS CAUTION", cls: "warning" };
    if (xw > cautionXw || rwyccMin === 3) return { text: "FAVORED • CAUTION", cls: "caution" };
    return { text: "FAVORED RWY", cls: "" };
  }

  const earthHost = ["earth", "nullschool", "net"].join(".");
  const frHost = ["flightradar24", "com"].join(".");
  const links = [
    ["Flugplan.is", "https://flugplan.is"],
    ["Veður.is Spá", "https://vedur.is"],
    ["Earth Nullschool", "https://" + earthHost + "/#current/wind/surface/level/orthographic=-18.5,64.8,2400"],
    ["FlightRadar24", "https://" + frHost],
  ];
  document.getElementById("quickLinks").innerHTML = links.map(([l, h]) => `<a class="qlink" href="${h}" target="_blank" rel="noopener noreferrer">${l}</a>`).join("");

  function minRwyCode(c) {
    if (!c) return 6;
    const nums = c.split("/").map(Number).filter(n => !isNaN(n));
    return nums.length ? Math.min(...nums) : 6;
  }

  function codeColor(c) {
    if (!c) return "var(--muted)";
    const min = minRwyCode(c);
    return min <= 3 ? "var(--red)" : (min === 4 ? "var(--amber)" : "var(--green)");
  }

  function updateStatusBar() {
    if (!state.data) return;
    const st = document.getElementById("status");
    if (!st) return;

    const tsMs = state.data.timestamp_ms;
    const ageMins = typeof tsMs === "number" ? Math.max(0, Math.floor((Date.now() - tsMs) / 60000)) : 0;

    st.classList.remove("aging", "stale");
    if (ageMins < 10) {
      st.innerHTML = `🟢 ${state.data.timestamp}`;
    } else if (ageMins < 30) {
      st.classList.add("aging");
      st.innerHTML = `🟡 ${ageMins}m • ${state.data.timestamp}`;
    } else {
      st.classList.add("stale");
      st.innerHTML = `🔴 STALE (${ageMins}m)`;
    }
  }

  let lastInputs = ["BIKF", "BIRK", "BIAR", "BIEG"];
  try {
    const savedSlots = JSON.parse(localStorage.getItem("iceland_dsp_slots") || "null");
    if (Array.isArray(savedSlots) && savedSlots.length === 4) {
      ["depInp", "destInp", "altInp", "alt2Inp"].forEach((id, i) => {
        const el = document.getElementById(id);
        if (el && typeof savedSlots[i] === "string") el.value = savedSlots[i];
      });
      lastInputs = [...savedSlots];
    }
  } catch (e) {}

  function getSlotCodes() {
    return [
      document.getElementById("depInp").value.toUpperCase().trim(),
      document.getElementById("destInp").value.toUpperCase().trim(),
      document.getElementById("altInp").value.toUpperCase().trim(),
      document.getElementById("alt2Inp").value.toUpperCase().trim(),
    ];
  }

  function selectSingleSlot(idx) {
    const slots = getSlotCodes();
    const code = slots[idx];
    if (!code || code.length !== 4 || !state.data || !state.data.airports.includes(code)) return;

    state.viewMode = "SINGLE";
    state.activeSlot = idx;
    render();
  }

  function toggleAllSlots() {
    if (!state.data) return;
    const slots = getSlotCodes();
    const validIndices = [0, 1, 2, 3].filter(i => slots[i] && slots[i].length === 4 && state.data.airports.includes(slots[i]));
    if (!validIndices.length) return;

    if (state.viewMode === "ALL") {
      state.viewMode = "SINGLE";
      state.activeSlot = validIndices.includes(1) ? 1 : validIndices[0];
    } else {
      state.viewMode = "ALL";
    }
    render();
  }

  async function loadData() {
    const slots = getSlotCodes();
    const dep = slots[0] || "BIKF";
    const dest = slots[1] || "BIRK";
    const extras = [slots[2], slots[3]].filter(c => c.length === 4).join(" ");

    if (state.viewMode === "SINGLE") {
      for (let i = 0; i < 4; i++) {
        if (slots[i].length === 4 && slots[i] !== lastInputs[i]) {
          state.activeSlot = i;
          break;
        }
      }
    }
    lastInputs = [...slots];
    try { localStorage.setItem("iceland_dsp_slots", JSON.stringify(slots)); } catch (e) {}

    const resp = await fetch(`/api/briefing?dep=${dep}&dest=${dest}&extras=${encodeURIComponent(extras)}`);
    state.data = await resp.json();
    if (!state.data.timestamp_ms) state.data.timestamp_ms = Date.now();
    recordLocalWind(state.data);

    const validIndices = [0, 1, 2, 3].filter(i => slots[i] && slots[i].length === 4 && state.data.airports.includes(slots[i]));
    if (!validIndices.includes(state.activeSlot)) {
      state.activeSlot = validIndices.includes(1) ? 1 : (validIndices[0] || 0);
    }
    render();
  }

  function evaluateRunway(icao, rwyName, hdg) {
    const d = state.data;
    const awos = (d.awos_map || {})[icao];
    const metar = (d.metar_map || {})[icao];
    const snow = (d.snowtam_map || {})[icao];
    const base = awos && (awos.default || Object.values(awos.runways || {})[0]);
    const rs = (awos && awos.runways && awos.runways[rwyName]) ? awos.runways[rwyName] : base;

    const usingAwos = Boolean(rs);
    const mAge = (!usingAwos && metar) ? getMetarAgeInfo(metar) : null;
    const oldMetarMins = (mAge && mAge.ageMins >= 120) ? mAge.ageMins : 0;

    const rd = rs ? rs.wdir : (metar ? metar.wdir : null);
    const wsp = rs ? rs.wspd : (metar ? (metar.wspd || 0) : 0);
    const wgs = rs ? rs.wgst : (metar ? metar.wgst : null);
    const eff = wgs || wsp;

    let hw = 0, xw = 0;
    if (typeof rd === "number" && eff > 0) {
      const rad = (rd - hdg) * Math.PI / 180;
      hw = Math.round(eff * Math.cos(rad));
      xw = Math.round(Math.abs(eff * Math.sin(rad)));
    }

    const cond = snow && snow.runways ? snow.runways[rwyName] : null;
    const rwyccMin = cond ? minRwyCode(cond.codes) : 6;

    const tailwindPenalty = hw < 0 ? Math.abs(hw) * 25 : 0;
    const score = (rwyccMin * 1000) - tailwindPenalty - (xw * 4) + hw;

    return { icao, rwyName, hdg, rs, metar, rd, wsp, wgs, hw, xw, cond, rwyccMin, score, usingAwos, oldMetarMins };
  }

  function buildRunwayCard(ev, showFavoredBadge) {
    const { icao, rwyName, hdg, rs, metar, rd, wsp, wgs, hw, xw, cond, rwyccMin, oldMetarMins } = ev;
    const { cautionXw, maxXw } = getCrosswindLimits();
    const xwCol = xw > maxXw ? "var(--red)" : (xw > cautionXw ? "var(--amber)" : "var(--green)");
    const dialCol = (xw > maxXw || hw <= -10) ? "var(--red)" : ((xw > cautionXw || hw <= -7) ? "var(--amber)" : "var(--green)");
    const wLine = (rd === "CALM" || wsp === 0) ? "CALM" : `${String(rd).padStart(3, "0")}°/${wsp}${wgs ? "G" + wgs : ""}kt`;

    const tVal = (rs && rs.tempAir != null) ? rs.tempAir : (metar && metar.temp != null ? Math.round(metar.temp) : null);
    const dpVal = (metar && metar.dewp != null) ? Math.round(metar.dewp) : null;
    const qnhVal = (metar && metar.altim != null) ? Math.round(metar.altim) : null;

    const line1Parts = [];
    if (tVal != null || dpVal != null) {
      line1Parts.push(`T/DP ${tVal != null ? tVal : "--"}/${dpVal != null ? dpVal : "--"}°`);
    }
    if (rs && rs.tempSurface != null) {
      line1Parts.push(`<span style="color:${rs.tempSurface <= 0 ? "var(--sky)" : "#cbd5e1"}">Sfc ${rs.tempSurface}°</span>`);
    }
    const qnhStr = qnhVal != null ? `QNH ${qnhVal}` : "";
    const tempTxt = line1Parts.length
      ? `${line1Parts.join(" | ")}${qnhStr ? `<br>${qnhStr}` : ""}`
      : (qnhStr || "T/DP: N/A");

    const condHtml = cond
      ? `<div class="rwy-cond" style="color:${codeColor(cond.codes)}">RWYCC: ${cond.codes}</div><div class="rwy-desc">${cond.desc}</div>`
      : (icao.startsWith("BI") ? `<div class="rwy-cond" style="color:var(--green)">RWYCC: 6/6/6</div><div class="rwy-desc">DRY / NO SNOWTAM</div>` : `<div class="rwy-desc">TAP FOR COMMS &amp; FIELD INFO</div>`);
    const arrowDeg = typeof rd === "number" ? (rd - hdg + 360) % 360 : 0;
    const arrowSvg = (typeof rd === "number" && wsp > 0)
      ? `<g transform="rotate(${arrowDeg} 18 18)"><line x1="18" y1="7" x2="18" y2="27" stroke="${dialCol}" stroke-width="2.5" stroke-linecap="round" /><polygon points="18,30 13.5,22 22.5,22" fill="${dialCol}" /></g>`
      : `<circle cx="18" cy="18" r="3" fill="var(--muted)" />`;
    const dialHtml = `<button type="button" class="wind-dial" onclick="openWindRose('${icao}','${rwyName}',${hdg})" aria-label="Wind rose history"><span class="n-lbl">RWY</span><svg width="56" height="56" viewBox="0 0 36 36"><circle cx="18" cy="18" r="13.5" fill="none" stroke="rgba(148,163,184,0.28)" stroke-width="0.9" stroke-dasharray="2,2" /><line x1="4" y1="18" x2="7.5" y2="18" stroke="#64748b" stroke-width="1.2" /><line x1="28.5" y1="18" x2="32" y2="18" stroke="#64748b" stroke-width="1.2" /><line x1="18" y1="5" x2="18" y2="31" stroke="#475569" stroke-width="3" stroke-linecap="round" />${arrowSvg}</svg><span class="s-lbl">ROSE</span></button>`;

    let badgeHtml = "";
    if (showFavoredBadge) {
      const badge = getFavoredBadge(xw, rwyccMin);
      badgeHtml = `<div class="best-tag ${badge.cls}">${badge.text}</div>`;
    }
    if (oldMetarMins >= 120) {
      const hrs = Math.floor(oldMetarMins / 60);
      const cls = oldMetarMins >= 180 ? "warning" : "caution";
      badgeHtml += `<div class="best-tag ${cls}" style="margin-left:${showFavoredBadge ? '4px' : '0'};">⚠ OLD METAR (${hrs}h+)</div>`;
    }

    const freqTxt = ((state.data.freq_cache || {})[icao]) || "";
    const snowRaw = (((state.data.snowtam_map || {})[icao]) || {}).raw || "";
    const snowHtml = snowRaw
      ? `<div class="rwy-zoom-snow"><div class="rwy-zoom-snow-lbl">ACTIVE SNOWTAM</div>${snowRaw}</div>`
      : "";

    const card = document.createElement("div");
    card.className = "rwy-card";
    card.innerHTML = `<div class="rwy-top"><div style="flex:1; min-width:0; cursor:pointer;" onclick="openRwyZoom('${icao}','${rwyName}',${hdg},event)">${badgeHtml}<div class="rwy-name">${rwyName} (${String(hdg).padStart(3, "0")}°)</div><div class="rwy-wind">${wLine}</div><div class="rwy-xw" style="color:${xwCol}">XW: ${xw} kt</div><div class="rwy-hw" style="color:${hw >= 0 ? "#e2e8f0" : "#fb923c"}">${hw >= 0 ? "HW: " + hw + "kt" : "TW: " + Math.abs(hw) + "kt"}</div></div>${dialHtml}</div><div class="rwy-temp" style="cursor:pointer;" onclick="openRwyZoom('${icao}','${rwyName}',${hdg},event)">${tempTxt}</div>${snowHtml}<div class="rwy-bottom" onclick="openApModal('${icao}')" role="button" tabindex="0" aria-label="Open airport frequencies and info">${condHtml}<div class="rwy-footer"><span class="rwy-freq">${freqTxt}</span><span class="rwy-more">${icao} • MORE ↗</span></div></div>`;
    return card;
  }

  function formatWindSummary(icao) {
    const d = state.data;
    const awos = (d.awos_map || {})[icao];
    const metar = (d.metar_map || {})[icao];
    const base = awos && (awos.default || Object.values(awos.runways || {})[0]);
    const isAwos = Boolean(base);
    const mAge = (!isAwos && metar) ? getMetarAgeInfo(metar) : null;
    const isOldMetar = Boolean(mAge && mAge.ageMins >= 120);

    const wd = base ? base.wdir : (metar ? metar.wdir : null);
    const ws = base ? base.wspd : (metar ? (metar.wspd || 0) : 0);
    const wg = base ? base.wgst : (metar ? metar.wgst : null);
    const wTxt = (wd === "CALM" || ws === 0) ? "CALM" : `${typeof wd === "number" ? String(wd).padStart(3, "0") + "°" : (wd || "VRB")}/${ws}${wg ? "G" + wg : ""}kt`;
    return { wTxt, isAwos, isOldMetar, ageMins: mAge ? mAge.ageMins : 0 };
  }

function parseDtgToUtcMs(dd, hh, mm, refMs = Date.now()) {
  const ref = new Date(refMs);
  let y = ref.getUTCFullYear();
  let m = ref.getUTCMonth();
  // Handle month rollover (e.g., Dec 31 seen on Jan 1)
  if (dd > 20 && ref.getUTCDate() < 10) {
    m -= 1;
    if (m < 0) { m = 11; y -= 1; }
  } else if (dd < 10 && ref.getUTCDate() > 20) {
    m += 1;
    if (m > 11) { m = 0; y += 1; }
  }
  return Date.UTC(y, m, dd, hh, mm, 0);
}

function getMetarAgeInfo(mObj) {
  let obsMs = typeof mObj.obsTime === "number" ? mObj.obsTime * 1000 : null;
  if (!obsMs && mObj.rawOb) {
    const m = mObj.rawOb.match(/(\\d{2})(\\d{2})(\\d{2})Z/);
    if (m) obsMs = parseDtgToUtcMs(+m[1], +m[2], +m[3]);
  }
  if (!obsMs) return null;

  const ageMins = Math.max(0, Math.floor((Date.now() - obsMs) / 60000));
  const hrs = Math.floor(ageMins / 60);
  const mins = ageMins % 60;
  const ageTxt = hrs > 0 ? `${hrs}h ${mins}m OLD` : `${ageMins}m OLD`;

  if (ageMins >= 180) return { cls: "age-old", label: `⚠ METAR ${ageTxt}`, isOld: true, ageMins };
  if (ageMins >= 75)  return { cls: "age-warn", label: `METAR ${ageTxt}`, isOld: false, ageMins };
  return { cls: "age-ok", label: `${ageMins}m ago`, isOld: false, ageMins };
}

function getTafStatusInfo(tafObj) {
  const raw = tafObj.rawTAF || "";
  const m = raw.match(/(\\d{2})(\\d{2})\/(\\d{2})(\\d{2})/);
  if (!m) return null;

  const startMs = parseDtgToUtcMs(+m[1], +m[2], 0);
  let endMs = parseDtgToUtcMs(+m[3], +m[4], 0);
  if (endMs < startMs) endMs += 86400000;

  const now = Date.now();
  if (now > endMs) {
    const expMins = Math.floor((now - endMs) / 60000);
    const hrs = Math.floor(expMins / 60);
    const expTxt = hrs > 0 ? `${hrs}h ${expMins % 60}m AGO` : `${expMins}m AGO`;
    return { cls: "age-old", label: `⚠ TAF EXPIRED (${expTxt})`, isExpired: true };
  }
  const remMins = Math.floor((endMs - now) / 60000);
  if (remMins <= 45) {
    return { cls: "age-warn", label: `TAF EXPIRES IN ${remMins}m`, isExpired: false };
  }
  return null;
}

  function render() {
    const d = state.data;
    if (!d) return;
    const slots = getSlotCodes();
    const validIndices = [0, 1, 2, 3].filter(i => slots[i] && slots[i].length === 4);
    const isAll = state.viewMode === "ALL" && validIndices.length > 1;

    slots.forEach((code, i) => {
      const b = document.getElementById("qBtn" + i);
      if (!b) return;
      b.textContent = code || "----";
      b.disabled = code.length !== 4;
      const isLit = code.length === 4 && (isAll || state.activeSlot === i);
      b.classList.toggle("active-ap", isLit);
    });

    const allBtn = document.getElementById("qBtnAll");
    if (allBtn) {
      allBtn.disabled = validIndices.length <= 1;
      allBtn.classList.toggle("active-ap", isAll);
    }

    const grid = document.getElementById("rwyGrid");
    grid.innerHTML = "";

    if (!isAll) {
      const t = slots[state.activeSlot] || d.dest;
      const { wTxt, isAwos, isOldMetar, ageMins } = formatWindSummary(t);
      const srcTag = isAwos
        ? "[ISAVIA AWOS]"
        : (isOldMetar ? `<span style="color:var(--red)">[⚠ METAR ${Math.floor(ageMins / 60)}h+ OLD]</span>` : "[METAR]");
      document.getElementById("windBanner").innerHTML = `${t}: ${wTxt} ${srcTag}`;
      const rwys = (d.runway_cache || {})[t] || [];
      rwys.forEach(([rwyName, hdg]) => {
        const ev = evaluateRunway(t, rwyName, hdg);
        grid.appendChild(buildRunwayCard(ev, false));
      });
    } else {
      const activeCodes = validIndices.map(i => slots[i]);
      const bannerParts = activeCodes.map(icao => {
        const { wTxt } = formatWindSummary(icao);
        return `${icao} ${wTxt}`;
      });
      document.getElementById("windBanner").innerHTML = bannerParts.join(" &nbsp;|&nbsp; ");

      activeCodes.forEach(icao => {
        const rwys = (d.runway_cache || {})[icao] || [];
        if (!rwys.length) return;
        const evaluated = rwys.map(([rwyName, hdg]) => evaluateRunway(icao, rwyName, hdg));
        evaluated.sort((a, b) => b.score - a.score);
        grid.appendChild(buildRunwayCard(evaluated[0], true));
      });
    }

    const feed = document.getElementById("feedArea");
    feed.innerHTML = "";
    const selectedCode = !isAll ? (slots[state.activeSlot] || d.dest) : null;
    const orderedFeedAirports = (selectedCode && d.airports.includes(selectedCode))
      ? [selectedCode, ...d.airports.filter(c => c !== selectedCode)]
      : d.airports;
    orderedFeedAirports.forEach(icao => {
      const mObj = (d.metar_map || {})[icao] || {};
      const tObj = (d.taf_map || {})[icao] || {};
      const m = mObj.rawOb || "No METAR";
      const tf = tObj.rawTAF || "No TAF";
      const s = ((d.snowtam_map || {})[icao] || {}).raw || "";

      const mAge = mObj.rawOb ? getMetarAgeInfo(mObj) : null;
      const tStat = tObj.rawTAF ? getTafStatusInfo(tObj) : null;
      const isStale = (mAge && mAge.isOld) || (tStat && tStat.isExpired);

      const cat = mObj.fltCat || "";
      const catHtml = cat
        ? `<span class="flt-cat cat-${cat}" onclick="openCatModal('${cat}')" role="button" tabindex="0" title="Tap for flight category thresholds">${cat}${mAge && mAge.isOld ? " (OLD)" : ""}</span>`
        : "";

      const mBadge = mAge ? `<span class="wx-age ${mAge.cls}">${mAge.label}</span>` : "";
      const tBadge = tStat ? `<span class="wx-age ${tStat.cls}">${tStat.label}</span>` : "";

      const div = document.createElement("div");
      div.className = `feed-card${isStale ? " has-stale" : ""}`;
      div.innerHTML = `
        <div class="feed-hdr">${icao}${catHtml}${mBadge}${tBadge}</div>
        <div class="${mAge && mAge.isOld ? "stale-txt" : ""}"><span class="lbl">METAR:</span> ${m}</div>
        <div class="${tStat && tStat.isExpired ? "stale-txt" : ""}"><span class="lbl">TAF:</span> ${tf}</div>
        ${s ? `<div class="snowtam"><span class="lbl">SNOWTAM:</span> ${s}</div>` : ""}
      `;
      feed.appendChild(div);
    });

    updateStatusBar();
  }
  let wxAnimState = {
    hdgUp: true,
    radarOn: true,
    wxOn: true,
    frames: [],
    frameIdx: 0,
    lastFrameStep: 0,
    rafId: null,
    particles: [],
    windDir: 0,
    windSpd: 0,
    wxType: "CLEAR"
  };

  function setRoseMins(m) {
    state.roseCtx.mins = m;
    updateRoseTfButtons();
    loadAndRenderWindRose();
  }

  function toggleHdgUpMode() {
    wxAnimState.hdgUp = !wxAnimState.hdgUp;
    const btn = document.getElementById("btnHdgToggle");
    if (btn) {
      btn.classList.toggle("on", wxAnimState.hdgUp);
      btn.textContent = wxAnimState.hdgUp ? "HDG" : "N-UP";
    }
    if (state.data && state.roseCtx.icao) loadAndRenderWindRose();
  }

  function toggleRadarLayer() {
    wxAnimState.radarOn = !wxAnimState.radarOn;
    const btn = document.getElementById("btnRadarToggle");
    if (btn) btn.classList.toggle("on", wxAnimState.radarOn);
    const badge = document.getElementById("radarTsBadge");
    if (badge) badge.style.display = wxAnimState.radarOn ? "block" : "none";
  }

  function toggleWxLayer() {
    wxAnimState.wxOn = !wxAnimState.wxOn;
    const btn = document.getElementById("btnWxToggle");
    if (btn) btn.classList.toggle("on", wxAnimState.wxOn);
  }

  function detectWeatherType(icao) {
    const d = state.data || {};
    const metar = (d.metar_map || {})[icao] || {};
    const raw = String(metar.rawOb || "").toUpperCase();
    if (/(?:^|\s)(?:-|\+|VC)?(?:TS|SH|BL|DR|FZ|MI|PR|BC)*(?:RA|DZ)*(?:SN|SG|GS|GR|PL|IC)(?:RA|DZ)*(?:\s|$)/.test(raw)) return "SNOW";
    if (/(?:^|\s)(?:-|\+|VC)?(?:TS|SH|FZ)?(?:RA|DZ)(?:\s|$)/.test(raw)) return "RAIN";
    const temp = metar.temp;
    if (/(?:^|\s)(?:BR|FG)(?:\s|$)/.test(raw)) return (typeof temp === "number" && temp <= 1) ? "SNOW" : "RAIN";
    return "CLEAR";
  }

  function openWindRose(icao, rwyName, hdg) {
    document.getElementById("rwyZoomModal").classList.remove("open");
    state.zoomCtx = null;
    state.roseCtx = { icao, rwyName, hdg, mins: state.roseCtx.mins || 60 };
    wxAnimState.frames = [];
    wxAnimState.frameIdx = 0;
    const badge = document.getElementById("radarTsBadge");
    if (badge) badge.textContent = "RDR: LOADING...";
    document.getElementById("roseModal").classList.add("open");
    pushModalHistory();
    updateRoseTfButtons();
    startWxCanvasLoop();
    loadAndRenderWindRose();
  }

  function closeWindRose() {
    hideAllModalsOnly();
    popModalHistory();
  }

  function updateRoseTfButtons() {
    [15, 30, 60].forEach(m => {
      const el = document.getElementById("tf" + m);
      if (el) el.classList.toggle("active", state.roseCtx.mins === m);
    });
  }

  function latLonToTileFloat(lat, lon, z) {
    const n = Math.pow(2, z);
    const x = ((lon + 180) / 360) * n;
    const latRad = lat * Math.PI / 180;
    const y = (1 - Math.log(Math.tan(latRad) + 1 / Math.cos(latRad)) / Math.PI) / 2 * n;
    return { x, y };
  }

  async function loadRadarFramesForAirport(icao, mins) {
    const info = ((state.data || {}).airport_info || {})[icao] || {};
    const metar = ((state.data || {}).metar_map || {})[icao] || {};
    const lat = info.lat != null ? info.lat : metar.lat;
    const lon = info.lon != null ? info.lon : metar.lon;
    if (lat == null || lon == null) {
      wxAnimState.frames = [];
      return;
    }

    try {
      const resp = await fetch("/api/radar");
      const json = await resp.json();
      const allFrames = json.frames || [];
      const count = mins === 15 ? 3 : (mins === 30 ? 4 : 7);
      const selected = allFrames.slice(-count);
      const z = 7;
      const center = latLonToTileFloat(lat, lon, z);
      const cxTile = Math.floor(center.x);
      const cyTile = Math.floor(center.y);
      const offX = (center.x - cxTile) * 256;
      const offY = (center.y - cyTile) * 256;

      const metersPerPx = (156543.03392 * Math.cos(lat * Math.PI / 180)) / Math.pow(2, z);
      const pxPerNm = 1852 / metersPerPx;

      const loaded = await Promise.all(selected.map(f => new Promise(resolve => {
        const tiles = [];
        let pending = 9;
        for (let dy = -1; dy <= 1; dy++) {
          for (let dx = -1; dx <= 1; dx++) {
            const img = new Image();
            img.crossOrigin = "anonymous";
            img.onload = () => { tiles.push({ dx, dy, img }); if (--pending === 0) resolve({ time: f.time, tiles, offX, offY, pxPerNm }); };
            img.onerror = () => { if (--pending === 0) resolve({ time: f.time, tiles, offX, offY, pxPerNm }); };
            img.src = `/api/radar_tile?path=${encodeURIComponent(f.path)}&z=${z}&x=${cxTile + dx}&y=${cyTile + dy}`;
          }
        }
      })));
      wxAnimState.frames = loaded;
      wxAnimState.frameIdx = Math.max(0, loaded.length - 1);
      if (!loaded.length) {
        const badge = document.getElementById("radarTsBadge");
        if (badge) badge.textContent = "RDR: NO DATA";
      }
    } catch (e) {
      wxAnimState.frames = [];
    }
  }

  async function loadAndRenderWindRose(isSilentRefresh = false) {
    const { icao, rwyName, hdg, mins } = state.roseCtx;
    document.getElementById("roseTitle").textContent = `${icao} — ${rwyName} (${String(hdg).padStart(3, "0")}°)`;
    if (!isSilentRefresh) {
      document.getElementById("roseSub").textContent = `${mins}M • LOADING...`;
    }

    let samples = [];
    let source = "AWOS";

    try {
      const resp = await fetch(`/api/windrose?icao=${icao}&rwy=${encodeURIComponent(rwyName)}&mins=${mins}`);
      const res = await resp.json();
      samples = res.samples || [];
      source = (res.source || "ISAVIA AWOS").replace("ISAVIA ", "");
    } catch (e) {}

    const cutoff = Date.now() - mins * 60 * 1000;
    const localAp = state.localWindHist[icao] || {};
    const localArr = (localAp[rwyName] || localAp.DEFAULT || []).filter(s => s.ts >= cutoff);
    if (localArr.length > samples.length) samples = localArr;

    if (!samples.length && state.data) {
      const ev = evaluateRunway(icao, rwyName, hdg);
      if (typeof ev.rd === "number" || ev.wsp > 0) {
        samples = [{ ts: Date.now(), wdir: ev.rd, wspd: ev.wspd, wgst: ev.wgs }];
      }
    }

    const liveEv = state.data ? evaluateRunway(icao, rwyName, hdg) : {};
    const latest = [...samples].sort((a, b) => a.ts - b.ts).pop() || {};
    wxAnimState.windDir = typeof liveEv.rd === "number" ? liveEv.rd : (typeof latest.wdir === "number" ? latest.wdir : hdg);
    wxAnimState.windSpd = (liveEv.wgs || liveEv.wsp) || (latest.wgst || latest.wspd || 0);
    wxAnimState.wxType = detectWeatherType(icao);

    document.getElementById("roseSub").textContent = `LAST ${mins}M • ${source} • WX: ${wxAnimState.wxType}`;
    renderRoseSvg(samples, rwyName, hdg);
    loadRadarFramesForAirport(icao, mins);
  }

  function renderRoseSvg(samples, rwyName, hdg) {
    const svg = document.getElementById("roseSvg");
    const colors = ["#38bdf8", "#4ade80", "#facc15", "#f87171"];
    const bins = Array.from({ length: 16 }, () => [0, 0, 0, 0]);
    const sectorMaxKt = Array(16).fill(0);
    let validDirCount = 0;
    let maxGust = 0;
    let maxXw = 0;

    samples.forEach(s => {
      const spd = s.wspd || 0;
      const eff = s.wgst || spd;
      if (eff > maxGust) maxGust = eff;

      if (typeof s.wdir === "number" && spd > 0) {
        validDirCount++;
        const xw = Math.round(Math.abs(eff * Math.sin((s.wdir - hdg) * Math.PI / 180)));
        if (xw > maxXw) maxXw = xw;

        const sector = Math.round(((s.wdir % 360) + 360) % 360 / 22.5) % 16;
        const bIdx = eff < 10 ? 0 : (eff < 20 ? 1 : (eff < 30 ? 2 : 3));
        bins[sector][bIdx] += 1;
        if (eff > sectorMaxKt[sector]) sectorMaxKt[sector] = eff;
      }
    });

    const maxBinTotal = Math.max(1, ...bins.map(b => b.reduce((a, c) => a + c, 0)));
    const maxPct = Math.round((maxBinTotal / Math.max(1, validDirCount)) * 100);
    const nmLabels = ["5 NM", "10 NM", "15 NM"];
    const nwRad = (-135 * Math.PI) / 180;
    const swRad = (135 * Math.PI) / 180;

    let html = "";
    [32, 64, 96].forEach((r, idx) => {
      html += `<circle cx="0" cy="0" r="${r}" fill="none" stroke="#334155" stroke-width="1.1" stroke-dasharray="${idx === 2 ? 'none' : '3,3'}" />`;
      const ringPct = Math.max(1, Math.round((maxPct * (idx + 1)) / 3));
      const px = ((r - 3) * Math.cos(nwRad)).toFixed(1);
      const py = ((r - 3) * Math.sin(nwRad)).toFixed(1);
      html += `<text x="${px}" y="${py}" text-anchor="end" fill="#94a3b8" font-size="7.5" font-family="monospace">${ringPct}%</text>`;

      const nx = ((r - 3) * Math.cos(swRad)).toFixed(1);
      const ny = ((r - 3) * Math.sin(swRad) + 7).toFixed(1);
      html += `<text x="${nx}" y="${ny}" text-anchor="end" fill="#38bdf8" opacity="0.85" font-size="7.5" font-weight="700" font-family="monospace">${nmLabels[idx]}</text>`;
    });

    html += `<line x1="-122" y1="0" x2="122" y2="0" stroke="#1e293b" stroke-width="1" />`;
    html += `<line x1="0" y1="-122" x2="0" y2="122" stroke="#1e293b" stroke-width="1" />`;

    const mapRot = wxAnimState.hdgUp ? -hdg : 0;
    const rotRad = (mapRot * Math.PI) / 180;

    [["N", 0, -112, "#38bdf8"], ["E", 114, 4, "#94a3b8"], ["S", 0, 119, "#94a3b8"], ["W", -114, 4, "#94a3b8"]].forEach(([txt, x, y, col]) => {
      const rx = (x * Math.cos(rotRad) - (y - 3) * Math.sin(rotRad)).toFixed(1);
      const ry = (x * Math.sin(rotRad) + (y - 3) * Math.cos(rotRad) + 3).toFixed(1);
      html += `<text x="${rx}" y="${ry}" text-anchor="middle" fill="${col}" font-weight="800" font-size="11" font-family="monospace">${txt}</text>`;
    });

    const halfSpan = 8.5 * Math.PI / 180;
    const maxRadiusSpan = 88;
    const oppHdg = (hdg + 180) % 360;
    const angleDiff = (a, b) => Math.abs(((a - b + 540) % 360) - 180);

    bins.forEach((buckets, sIdx) => {
      const total = buckets.reduce((a, c) => a + c, 0);
      if (total <= 0) return;
      const deg = sIdx * 22.5;
      const dispDeg = (deg + mapRot + 360) % 360;
      const centerRad = (dispDeg - 90) * Math.PI / 180;
      const a1 = centerRad - halfSpan;
      const a2 = centerRad + halfSpan;
      let r0 = 8;

      buckets.forEach((count, bIdx) => {
        if (count <= 0) return;
        const dr = (count / maxBinTotal) * maxRadiusSpan;
        const r1 = r0 + dr;
        const x1 = (r0 * Math.cos(a1)).toFixed(1), y1 = (r0 * Math.sin(a1)).toFixed(1);
        const x2 = (r1 * Math.cos(a1)).toFixed(1), y2 = (r1 * Math.sin(a1)).toFixed(1);
        const x3 = (r1 * Math.cos(a2)).toFixed(1), y3 = (r1 * Math.sin(a2)).toFixed(1);
        const x4 = (r0 * Math.cos(a2)).toFixed(1), y4 = (r0 * Math.sin(a2)).toFixed(1);
        html += `<path d="M ${x1} ${y1} L ${x2} ${y2} A ${r1} ${r1} 0 0 1 ${x3} ${y3} L ${x4} ${y4} A ${r0} ${r0} 0 0 0 ${x1} ${y1} Z" fill="${colors[bIdx]}" fill-opacity="0.88" stroke="#0f172a" stroke-width="0.8" />`;
        r0 = r1;
      });

      const kt = sectorMaxKt[sIdx];
      if (kt > 0 && (total === maxBinTotal || total / Math.max(1, validDirCount) >= 0.2)) {
        const nearRwyBadge = r0 > 66 && (angleDiff(deg, hdg) < 18 || angleDiff(deg, oppHdg) < 18);
        const lblRad = nearRwyBadge ? centerRad - 0.24 : centerRad;
        const lblR = nearRwyBadge ? Math.min(76, r0 - 4) : Math.min(104, r0 + 10);
        const lx = (lblR * Math.cos(lblRad)).toFixed(1);
        const ly = (lblR * Math.sin(lblRad) + 3).toFixed(1);
        const ktCol = kt >= 30 ? "#f87171" : (kt >= 20 ? "#facc15" : (kt >= 10 ? "#4ade80" : "#38bdf8"));
        html += `<text x="${lx}" y="${ly}" text-anchor="middle" fill="${ktCol}" stroke="#0f172a" stroke-width="2.5" paint-order="stroke" font-size="8" font-weight="800" font-family="monospace">${kt}kt</text>`;
      }
    });

    const rwyNumStr = rwyName.replace(/^RWY\s+/i, "");
    const oppNum = ((parseInt(rwyNumStr, 10) + 18) % 36) || 36;
    const oppSide = rwyNumStr.endsWith("L") ? "R" : (rwyNumStr.endsWith("R") ? "L" : (rwyNumStr.endsWith("C") ? "C" : ""));
    const oppStr = String(oppNum).padStart(2, "0") + oppSide;
    const rwyRot = hdg + mapRot;

    html += `<g transform="rotate(${rwyRot})">`;
    html += `<line x1="0" y1="-86" x2="0" y2="86" stroke="#f8fafc" stroke-width="2" stroke-dasharray="5,4" opacity="0.85" />`;
    html += `<g transform="translate(0,-91.5) rotate(${-rwyRot})">`;
    html += `<rect x="-13" y="-6.5" width="26" height="13" rx="3" fill="#0f172a" stroke="#f8fafc" stroke-width="1" />`;
    html += `<text x="0" y="3" text-anchor="middle" fill="#f8fafc" font-size="8.5" font-weight="800" font-family="monospace">${oppStr}</text>`;
    html += `</g>`;
    html += `<g transform="translate(0,91.5) rotate(${-rwyRot})">`;
    html += `<rect x="-13" y="-6.5" width="26" height="13" rx="3" fill="#0f172a" stroke="#38bdf8" stroke-width="1.2" />`;
    html += `<text x="0" y="3" text-anchor="middle" fill="#38bdf8" font-size="8.5" font-weight="800" font-family="monospace">${rwyNumStr}</text>`;
    html += `</g>`;
    html += `</g>`;
    html += `<g transform="rotate(${rwyRot})">`;
    html += `<path d="M 0 53 L 1.8 59 L 11 64 L 11 66.5 L 1.8 64 L 1.8 70 L 5 72.5 L 5 74.5 L 0 73 L -5 74.5 L -5 72.5 L -1.8 70 L -1.8 64 L -11 66.5 L -11 64 L -1.8 59 Z" fill="#f8fafc" stroke="#0f172a" stroke-width="0.9" stroke-linejoin="round" opacity="0.95" />`;
    html += `</g>`;
    html += `<circle cx="0" cy="0" r="8" fill="#0f172a" stroke="#475569" stroke-width="1.5" />`;
    svg.innerHTML = html;

    let prevTxt = "CALM";
    if (validDirCount > 0) {
      let bestSector = 0;
      bins.forEach((b, idx) => {
        if (b.reduce((a, c) => a + c, 0) > bins[bestSector].reduce((a, c) => a + c, 0)) bestSector = idx;
      });
      prevTxt = `${String(Math.round(bestSector * 22.5)).padStart(3, "0")}°`;
    }
    document.getElementById("roseStats").innerHTML =
      `<span>PREV: ${prevTxt}</span><span>MAX: ${maxGust}kt</span><span>XW: ${maxXw}kt</span><span>OBS:${samples.length}</span>`;

    renderSpeedSparkline(samples);
  }

  function drawSnowflake(ctx, x, y, r, rot) {
    ctx.save();
    ctx.translate(x, y);
    ctx.rotate(rot);
    ctx.beginPath();
    for (let i = 0; i < 6; i++) {
      const a = (i * Math.PI) / 3;
      const ex = Math.cos(a) * r;
      const ey = Math.sin(a) * r;
      ctx.moveTo(0, 0);
      ctx.lineTo(ex, ey);
      const bx = Math.cos(a) * (r * 0.58);
      const by = Math.sin(a) * (r * 0.58);
      ctx.moveTo(bx, by);
      ctx.lineTo(bx + Math.cos(a + 0.55) * (r * 0.35), by + Math.sin(a + 0.55) * (r * 0.35));
      ctx.moveTo(bx, by);
      ctx.lineTo(bx + Math.cos(a - 0.55) * (r * 0.35), by + Math.sin(a - 0.55) * (r * 0.35));
    }
    ctx.stroke();
    ctx.restore();
  }

  function startWxCanvasLoop() {
    if (wxAnimState.rafId) cancelAnimationFrame(wxAnimState.rafId);
    wxAnimState.particles = Array.from({ length: 55 }, () => ({
      x: Math.random(),
      y: Math.random(),
      sz: 2.5 + Math.random() * 3.5,
      rot: Math.random() * Math.PI * 2,
      spin: (Math.random() - 0.5) * 0.03,
      drift: 0.7 + Math.random() * 0.6
    }));

    function tick(now) {
      const modal = document.getElementById("roseModal");
      if (!modal || !modal.classList.contains("open")) {
        wxAnimState.rafId = null;
        return;
      }

      const canvas = document.getElementById("wxCanvas");
      if (canvas) {
        const dpr = Math.min(2, window.devicePixelRatio || 1);
        const rect = canvas.getBoundingClientRect();
        const w = Math.max(1, Math.round(rect.width * dpr));
        const h = Math.max(1, Math.round(rect.height * dpr));
        if (canvas.width !== w || canvas.height !== h) {
          canvas.width = w;
          canvas.height = h;
        }

        const ctx = canvas.getContext("2d");
        ctx.clearRect(0, 0, w, h);

        if (wxAnimState.radarOn && wxAnimState.frames.length) {
          if (now - wxAnimState.lastFrameStep > 650) {
            wxAnimState.frameIdx = (wxAnimState.frameIdx + 1) % wxAnimState.frames.length;
            wxAnimState.lastFrameStep = now;
          }
          const frame = wxAnimState.frames[wxAnimState.frameIdx];
          if (frame && frame.tiles.length) {
            const target15NmPx = (w * 0.5) * (96 / 130);
            const scale = target15NmPx / (15 * frame.pxPerNm);
            ctx.save();
            ctx.globalAlpha = 0.34;
            ctx.translate(w * 0.5, h * 0.5);
            if (wxAnimState.hdgUp) ctx.rotate((-(state.roseCtx.hdg || 0) * Math.PI) / 180);
            ctx.scale(scale, scale);
            frame.tiles.forEach(t => {
              ctx.drawImage(t.img, t.dx * 256 - frame.offX, t.dy * 256 - frame.offY, 256, 256);
            });
            ctx.restore();

            const badge = document.getElementById("radarTsBadge");
            if (badge) {
              const dt = new Date(frame.time * 1000);
              const hh = String(dt.getUTCHours()).padStart(2, "0");
              const mm = String(dt.getUTCMinutes()).padStart(2, "0");
              badge.textContent = `RDR: ${hh}:${mm}Z`;
            }
          }
        }

        if (wxAnimState.wxOn && wxAnimState.wxType !== "CLEAR") {
          const spd = wxAnimState.windSpd || 0;
          const speedMult = 0.35 + Math.min(35, spd) * 0.085;
          const mapRot = wxAnimState.hdgUp ? -(state.roseCtx.hdg || 0) : 0;
          const moveRad = ((wxAnimState.windDir + mapRot + 180 - 90) * Math.PI) / 180;
          const calmFall = spd === 0 ? 0.0012 : 0;
          const vx = Math.cos(moveRad) * speedMult * 0.0045;
          const vy = (Math.sin(moveRad) * speedMult * 0.0045) + calmFall;
          ctx.save();
          if (wxAnimState.wxType === "SNOW") {
            ctx.strokeStyle = "rgba(226, 232, 240, 0.45)";
            ctx.lineWidth = Math.max(1, 1.1 * dpr);
            wxAnimState.particles.forEach(p => {
              p.x = (p.x + vx * p.drift + 1) % 1;
              p.y = (p.y + vy * p.drift + 1) % 1;
              p.rot += p.spin * (1 + spd * 0.05);
              drawSnowflake(ctx, p.x * w, p.y * h, p.sz * dpr, p.rot);
            });
          } else {
            ctx.strokeStyle = "rgba(125, 211, 252, 0.28)";
            ctx.lineWidth = Math.max(1, 1.2 * dpr);
            const streakLen = (6 + spd * 0.35) * dpr;
            const ang = Math.atan2(vy, vx);
            wxAnimState.particles.forEach(p => {
              p.x = (p.x + vx * p.drift * 1.6 + 1) % 1;
              p.y = (p.y + vy * p.drift * 1.6 + 1) % 1;
              const px = p.x * w;
              const py = p.y * h;
              ctx.beginPath();
              ctx.moveTo(px, py);
              ctx.lineTo(px - Math.cos(ang) * streakLen, py - Math.sin(ang) * streakLen);
              ctx.stroke();
            });
          }
          ctx.restore();
        }
      }

      wxAnimState.rafId = requestAnimationFrame(tick);
    }

    wxAnimState.rafId = requestAnimationFrame(tick);
  }

  function renderSpeedSparkline(samples) {
    const svg = document.getElementById("sparkSvg");
    if (!svg) return;
    if (!samples || !samples.length) {
      svg.innerHTML = `<text x="160" y="35" text-anchor="middle" fill="#64748b" font-size="10" font-family="monospace">NO SPEED DATA</text>`;
      return;
    }

    const sorted = [...samples].sort((a, b) => a.ts - b.ts);
    const maxVal = Math.max(15, ...sorted.map(s => Math.max(s.wspd || 0, s.wgst || 0)));
    const padL = 26, padR = 8, padT = 12, padB = 12;
    const w = 320 - padL - padR;
    const h = 62 - padT - padB;

    const minTs = sorted[0].ts;
    const maxTs = sorted[sorted.length - 1].ts;
    const spanTs = Math.max(1, maxTs - minTs);

    const getX = (ts) => sorted.length === 1 ? padL + w / 2 : padL + ((ts - minTs) / spanTs) * w;
    const getY = (kt) => padT + h - (Math.min(maxVal, Math.max(0, kt)) / maxVal) * h;

    let sHtml = "";
    [maxVal, Math.round(maxVal / 2)].forEach(val => {
      const y = getY(val).toFixed(1);
      sHtml += `<text x="${padL - 4}" y="${Number(y) + 3}" text-anchor="end" fill="#64748b" font-size="8" font-family="monospace">${val}</text>`;
    });

    sHtml += `<text x="${padL}" y="8" fill="#38bdf8" font-size="8" font-weight="800" font-family="monospace">MEAN KT</text>`;
    sHtml += `<text x="${padL + 46}" y="8" fill="#facc15" font-size="8" font-weight="800" font-family="monospace">• GUST KT</text>`;
    sHtml += `<text x="${320 - padR}" y="8" text-anchor="end" fill="#64748b" font-size="8" font-family="monospace">OLD → NOW</text>`;

    const spdPts = sorted.map((s) => `${getX(s.ts).toFixed(1)},${getY(s.wspd || 0).toFixed(1)}`);
    if (spdPts.length > 1) {
      const firstX = getX(sorted[0].ts).toFixed(1);
      const lastX = getX(sorted[sorted.length - 1].ts).toFixed(1);
      const baseY = (padT + h).toFixed(1);
      sHtml += `<polygon points="${firstX},${baseY} ${spdPts.join(" ")} ${lastX},${baseY}" fill="#38bdf8" fill-opacity="0.14" />`;
      sHtml += `<polyline points="${spdPts.join(" ")}" fill="none" stroke="#38bdf8" stroke-width="1.8" stroke-linejoin="round" />`;
    } else {
      const [cx, cy] = spdPts[0].split(",");
      sHtml += `<circle cx="${cx}" cy="${cy}" r="3" fill="#38bdf8" />`;
    }

    const gustPts = [];
    sorted.forEach((s) => {
      if (s.wgst != null && s.wgst > (s.wspd || 0)) {
        const gx = getX(s.ts).toFixed(1);
        const gy = getY(s.wgst).toFixed(1);
        gustPts.push(`${gx},${gy}`);
        const gCol = s.wgst >= 30 ? "#f87171" : "#facc15";
        sHtml += `<circle cx="${gx}" cy="${gy}" r="2.2" fill="${gCol}" />`;
      }
    });
    if (gustPts.length > 1) {
      sHtml += `<polyline points="${gustPts.join(" ")}" fill="none" stroke="#facc15" stroke-width="1.2" stroke-dasharray="3,2" opacity="0.85" />`;
    }
    svg.innerHTML = sHtml;
  }

  try {
    const saved = localStorage.getItem("iceland_dsp_cache");
    if (saved) { state.data = JSON.parse(saved); render(); }
  } catch (e) {}

  async function safeLoadData() {
    const st = document.getElementById("status");
    state.isFetching = true;
    if (st && !state.data) {
      st.classList.remove("aging", "stale");
      st.innerHTML = "Loading...";
    }
    try {
      await loadData();
      state.isFetching = false;
      if (state.data) {
        try { localStorage.setItem("iceland_dsp_cache", JSON.stringify(state.data)); } catch (e) {}
        updateStatusBar();
        if (document.getElementById("rwyZoomModal").classList.contains("open")) renderZoomedRunway();
        if (document.getElementById("roseModal").classList.contains("open")) loadAndRenderWindRose(true);
      }
    } catch (err) {
      state.isFetching = false;
      if (state.data) updateStatusBar();
      else if (st) st.innerHTML = "Waking (~15s)...";
    }
  }

  safeLoadData();

  function resumeApp() {
    if (state.data) render();
    state.countdown = 15;
    safeLoadData();
  }

  document.addEventListener("visibilitychange", () => { if (document.visibilityState === "visible") resumeApp(); });
  window.addEventListener("pageshow", resumeApp);
  window.addEventListener("focus", resumeApp);

  setInterval(() => {
    if (document.visibilityState !== "visible") return;
    state.countdown -= 1;
    if (state.countdown <= 0) {
      state.countdown = 15;
      safeLoadData();
    } else if (state.data) {
      updateStatusBar();
    }
  }, 1000);

  window.addEventListener("scroll", () => {
    const grid = document.getElementById("rwyGrid");
    const sz = document.getElementById("stickyZoom");
    if (grid && sz) sz.classList.toggle("show", grid.getBoundingClientRect().bottom < 70);
  }, { passive: true });

  if ("serviceWorker" in navigator) navigator.serviceWorker.register("/sw.js").catch(() => {});
</script></body></html>
"""

SW_JS = """
const CACHE_NAME = "iceland-dispatch-v86";
self.addEventListener("install", e => {
  self.skipWaiting();
  e.waitUntil(caches.open(CACHE_NAME).then(c => c.addAll(["/", "/manifest.json", "/icon.png"])));
});
self.addEventListener("activate", e => {
  e.waitUntil(
    caches.keys().then(keys =>
      Promise.all(keys.filter(k => k !== CACHE_NAME).map(k => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});
self.addEventListener("fetch", e => {
  const url = new URL(e.request.url);
  if (url.pathname.startsWith("/api/")) {
    e.respondWith(fetch(e.request));
    return;
  }
  if (e.request.mode === "navigate" || url.pathname === "/") {
    e.respondWith(
      fetch(e.request).then(res => {
        const clone = res.clone();
        caches.open(CACHE_NAME).then(c => c.put(e.request, clone));
        return res;
      }).catch(() => caches.match(e.request))
    );
    return;
  }
  e.respondWith(
    caches.match(e.request).then(cached => cached || fetch(e.request))
  );
});
"""

MANIFEST_JSON = json.dumps({
    "name": "Iceland Pilot Dispatch",
    "short_name": "Iceland Dispatch",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "launch_handler": {"client_mode": "navigate-existing"},
    "background_color": "#0f172a",
    "theme_color": "#0f172a",
    "icons": [
        {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": "/icon.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"},
    ],
})


class MobileHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            self._handle_get()
        except Exception as e:
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": str(e)}).encode("utf-8"))

    def _handle_get(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/icon.png", "/icon-192.png"):
            body = ICON_192_PNG if parsed.path == "/icon-192.png" else ICON_PNG
            self.send_response(200)
            self.send_header("Content-Type", "image/png")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "public, max-age=31536000, immutable")
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/sw.js":
            body = SW_JS.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript")
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/manifest.json":
            body = MANIFEST_JSON.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/manifest+json")
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/api/radar":
            _, frames = fetch_radar_frames()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(json.dumps({"frames": frames}).encode("utf-8"))
        elif parsed.path == "/api/radar_tile":
            qs = urllib.parse.parse_qs(parsed.query)
            path = qs.get("path", [""])[0]
            z = qs.get("z", ["7"])[0]
            x = qs.get("x", ["0"])[0]
            y = qs.get("y", ["0"])[0]
            png = fetch_radar_tile(path, z, x, y) if path.startswith("/v2/radar/") else None
            if png:
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Cache-Control", "public, max-age=600")
                self.end_headers()
                self.wfile.write(png)
            else:
                self.send_response(204)
                self.end_headers()
        elif parsed.path == "/api/windrose":
            qs = urllib.parse.parse_qs(parsed.query)
            icao = qs.get("icao", ["BIKF"])[0].upper().strip()
            rwy = qs.get("rwy", [""])[0].upper().strip()
            try:
                mins = int(qs.get("mins", ["60"])[0])
                mins = mins if mins in (15, 30, 60) else 60
            except ValueError:
                mins = 60
            data = get_wind_history(icao, rwy, mins)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(json.dumps(data).encode("utf-8"))
        elif parsed.path == "/api/briefing":
            qs = urllib.parse.parse_qs(parsed.query)
            data = build_briefing(
                qs.get("dep", ["BIKF"])[0],
                qs.get("dest", ["BIRK"])[0],
                [x for x in re.split(r"[\s,]+", qs.get("extras", ["BIAR BIEG"])[0]) if x],
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(json.dumps(data).encode("utf-8"))
        else:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(MOBILE_HTML.encode("utf-8"))

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=background_awos_loop, daemon=True).start()
    port = int(os.environ.get("PORT", 8080))
    ThreadingHTTPServer(("0.0.0.0", port), MobileHandler).serve_forever()





