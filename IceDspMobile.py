import json
import os
import re
import ssl
import struct
import urllib.error
import urllib.parse
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import certifi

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


def fetch_json(endpoint, params=None):
    host = "https://aviationweather.gov"
    base = host + "/api/data/" + endpoint
    query = "?format=json"
    if params:
        query += "&" + "&".join(f"{k}={v}" for k, v in params.items() if v)
    url = base + query
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.0"})
    context = ssl.create_default_context(cafile=certifi.where())
    try:
        with urllib.request.urlopen(req, timeout=12, context=context) as resp:
            if resp.status == 204:
                return []
            raw = resp.read().decode("utf-8").strip()
            return json.loads(raw) if raw else []
    except urllib.error.HTTPError as e:
        if e.code == 204:
            return []
        raise


def fetch_isavia_snowtams():
    """Fetches and parses live SNOWTAM runway condition codes from Isavia ANS."""
    url = "https://" + "avians.is/en/c-preflight-information/snowtam"
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.0"})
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
    """Fetches live 2-min AWOS wind & surface temps from Isavia (iws.isavia.is) in parallel."""
    awos_map = {}
    context = ssl.create_default_context(cafile=certifi.where())
    bi_airports = [a for a in airports if a.startswith("BI")]

    def fetch_one(icao):
        url = "https://" + "iws.isavia.is/weather/" + icao
        req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.0"})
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


def build_briefing(dep, dest, extras):
    ordered = []
    for code in [dep, dest] + extras:
        c = code.upper().strip()
        if len(c) == 4 and c.isalnum() and c not in ordered:
            ordered.append(c)
    ids_str = ",".join(ordered)
    missing = [a for a in ordered if a not in runway_cache or a not in freq_cache]
    with ThreadPoolExecutor(max_workers=5) as pool:
        f_metar = pool.submit(fetch_json, "metar", {"ids": ids_str})
        f_taf = pool.submit(fetch_json, "taf", {"ids": ids_str})
        f_snow = pool.submit(fetch_isavia_snowtams)
        f_awos = pool.submit(fetch_isavia_awos, ordered)
        f_ap = pool.submit(fetch_json, "airport", {"ids": ",".join(missing)}) if missing else None
        metars, tafs, snowtam_map, awos_map = f_metar.result(), f_taf.result(), f_snow.result(), f_awos.result()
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
    }


MOBILE_HTML = """<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
<meta name="apple-mobile-web-app-capable" content="yes" />
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
<title>Iceland Dispatch</title>
<link rel="manifest" href="/manifest.json" />
<link rel="icon" type="image/png" href="/icon.png" />
<link rel="apple-touch-icon" href="/icon.png" />
<style>
  :root { --bg:#0f172a; --panel:#1e293b; --border:#334155; --sky:#38bdf8; --green:#4ade80; --amber:#facc15; --red:#f87171; --text:#f1f5f9; --muted:#94a3b8; }
  * { box-sizing:border-box; margin:0; padding:0; -webkit-tap-highlight-color:transparent; }
  body { background:var(--bg); color:var(--text); font-family:-apple-system,BlinkMacSystemFont,sans-serif; padding:12px 12px 28px; font-size:15px; }
  .topbar { display:flex; justify-content:space-between; align-items:center; gap:6px; margin-bottom:10px; }
  .title { font-family:"SF Mono",Menlo,monospace; font-weight:800; color:var(--sky); font-size:15px; flex-shrink:0; }
  .status { font-size:11px; color:var(--green); font-family:"SF Mono",Menlo,monospace; line-height:1.25; text-align:center; }
  .disclaimer { background:#1e293b; border-left:3px solid var(--amber); border-radius:6px; padding:7px 10px; margin-bottom:9px; font-size:11.5px; line-height:1.38; color:#cbd5e1; }
  .disclaimer strong { color:#fde047; }
  .disclaimer a { color:var(--sky); text-decoration:underline; }
  .status.aging { color:var(--amber); }
  .status.stale { color:var(--red); font-weight:700; }
  .field-grp { display:flex; flex-direction:column; gap:3px; flex:1; min-width:0; }
  .field-lbl { font-size:10px; font-weight:800; color:var(--muted); font-family:"SF Mono",Menlo,monospace; padding-left:2px; letter-spacing:0.5px; }
  .route-row { display:flex; gap:6px; margin-bottom:6px; align-items:flex-end; }
  .route-row input { width:100%; background:#1e293b; border:1px solid #475569; border-radius:8px; color:#f8fafc; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:14px; padding:8px 2px; text-align:center; text-transform:uppercase; }
  .route-row .btn { height:35px; width:46px; padding:0; flex-shrink:0; }
  .fav-row { display:flex; gap:6px; margin-bottom:12px; }
  .fav-btn { flex:1; min-width:0; background:#0f2942; border:1px solid #1e4976; border-radius:8px; color:var(--sky); font-family:"SF Mono",Menlo,monospace; font-weight:800; font-size:14px; padding:8px 2px; text-align:center; cursor:pointer; }
  .fav-btn.active-ap { border:2px solid var(--sky); background:#0284c7; color:white; }
  .fav-btn:disabled { opacity:0.35; cursor:default; }
  .rwy-card { display:flex; flex-direction:column; background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; font-family:"SF Mono",Menlo,monospace; }
  .rwy-footer { display:flex; justify-content:space-between; align-items:center; margin-top:auto; padding-top:6px; font-size:0.75em; font-weight:800; }
  .rwy-freq { color:var(--muted); }
  .rwy-icao { color:var(--sky); letter-spacing:0.5px; }
  .best-tag { display:inline-block; background:rgba(56,189,248,0.16); color:var(--sky); border:1px solid rgba(56,189,248,0.35); border-radius:4px; padding:1px 5px; font-size:0.68em; font-weight:800; margin-bottom:3px; }
  .btn { background:#0284c7; color:white; border:none; border-radius:8px; padding:8px 14px; font-weight:700; font-size:14px; cursor:pointer; }
  .sticky-hdr { position: sticky; top: 0; z-index: 50; background: var(--bg); padding: 8px 12px 6px; margin: 0 -12px 10px; border-bottom: 1px solid var(--border); }
  .wind-banner { background:var(--panel); border-left:4px solid var(--sky); border-radius:6px; padding:8px 10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:12.5px; line-height:1.35; }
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
  .rwy-cond { margin-top:6px; padding-top:6px; border-top:1px dashed var(--border); font-weight:800; font-size:0.87em; }
  .rwy-desc { font-size:0.75em; color:var(--muted); margin-top:2px; }
  .rwy-top { display:flex; justify-content:space-between; align-items:flex-start; gap:6px; }
  .rwy-top > div:first-child { min-width:0; }
  .wind-dial { position:relative; width:42px; height:42px; flex-shrink:0; border:1px solid var(--border); border-radius:50%; background:rgba(15,23,42,0.55); display:flex; align-items:center; justify-content:center; }
  .wind-dial .n-lbl { position:absolute; top:-6px; left:50%; transform:translateX(-50%); background:var(--panel); padding:0 3px; font-size:9px; font-weight:800; color:var(--muted); line-height:1; }
  .quick-links { display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:16px; }
  .qlink { display:block; text-align:center; text-decoration:none; background:#334155; color:white; padding:11px 8px; border-radius:8px; font-weight:700; font-size:0.93em; }
  .feed-card { background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-size:0.84em; line-height:1.45; overflow-wrap:anywhere; }
  .feed-hdr { color:var(--sky); font-weight:800; font-size:0.95em; margin-bottom:4px; }
  .lbl { color:var(--muted); font-weight:700; }
  .snowtam { color:#fde047; margin-top:4px; }
</style></head><body>
  <div class="topbar">
    <div class="title">AS_ICE</div>
    <div class="status" id="status">Loading...</div>
    <div style="display:flex;gap:6px;flex-shrink:0;"><button class="btn" onclick="changeZoom(-0.1)">A-</button><button class="btn" onclick="changeZoom(0.1)">A+</button></div>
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
  <div class="fav-row">
    <button class="fav-btn" id="qBtn0" onclick="toggleSlot(0)">BIKF</button>
    <button class="fav-btn" id="qBtn1" onclick="toggleSlot(1)">BIRK</button>
    <button class="fav-btn" id="qBtn2" onclick="toggleSlot(2)">BIAR</button>
    <button class="fav-btn" id="qBtn3" onclick="toggleSlot(3)">BIEG</button>
    <button class="fav-btn" id="qBtnAll" style="flex:0 0 46px;" onclick="toggleAllSlots()">ALL</button>
  </div>
  <div class="sticky-hdr">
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
  <script>
  let state = {
    selectedSlots: [ 1 ],
    data: null,
    countdown: 15,
    isFetching: false,
    zoom: parseFloat(localStorage.getItem("iceland_dsp_zoom") || "1.0")
  };

  function applyZoom() {
    document.body.style.fontSize = (15 * state.zoom) + "px";
    try { localStorage.setItem("iceland_dsp_zoom", String(state.zoom)); } catch (e) {}
  }
  function changeZoom(delta) {
    state.zoom = Math.min(1.35, Math.max(0.8, Math.round((state.zoom + delta) * 10) / 10));
    applyZoom();
  }
  applyZoom();

  const earthHost = ["earth", "nullschool", "net"].join(".");
  const frHost = ["flightradar24", "com"].join(".");
  const links = [
    ["Flugplan.is", "https://flugplan.is"],
    ["Veður.is Spá", "https://vedur.is"],
    ["Earth Nullschool", "https://" + earthHost + "/#current/wind/surface/level/orthographic=-18.5,64.8,2400"],
    ["FlightRadar24", "https://" + frHost],
  ];
  document.getElementById("quickLinks").innerHTML = links.map(([l, h]) => `<a class="qlink" href="${h}" target="_top">${l}</a>`).join("");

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
      st.innerHTML = `🟢 Updated<br>${state.data.timestamp}`;
    } else if (ageMins < 30) {
      st.classList.add("aging");
      st.innerHTML = `🟡 ${ageMins}m old<br>${state.data.timestamp}`;
    } else {
      st.classList.add("stale");
      st.innerHTML = `🔴 STALE (${ageMins}m)<br>${state.data.timestamp}`;
    }
  }

  let lastInputs = ["BIKF", "BIRK", "BIAR", "BIEG"];

  function getSlotCodes() {
    return [
      document.getElementById("depInp").value.toUpperCase().trim(),
      document.getElementById("destInp").value.toUpperCase().trim(),
      document.getElementById("altInp").value.toUpperCase().trim(),
      document.getElementById("alt2Inp").value.toUpperCase().trim(),
    ];
  }

  function toggleSlot(idx) {
    const slots = getSlotCodes();
    const code = slots[idx];
    if (!code || code.length !== 4 || !state.data || !state.data.airports.includes(code)) return;

    const pos = state.selectedSlots.indexOf(idx);
    if (pos !== -1) {
      if (state.selectedSlots.length > 1) {
        state.selectedSlots.splice(pos, 1);
      }
    } else {
      state.selectedSlots.push(idx);
      state.selectedSlots.sort((a, b) => a - b);
    }
    render();
  }

  function toggleAllSlots() {
    if (!state.data) return;
    const slots = getSlotCodes();
    const validIndices = [ 0, 1, 2, 3 ].filter(i => slots[i] && slots[i].length === 4 && state.data.airports.includes(slots[i]));
    if (!validIndices.length) return;

    if (state.selectedSlots.length >= validIndices.length) {
      state.selectedSlots = validIndices.includes(1) ? [ 1 ] : [ validIndices[ 0 ] ];
    } else {
      state.selectedSlots = validIndices;
    }
    render();
  }

  async function loadData() {
    const slots = getSlotCodes();
    const dep = slots[ 0 ] || "BIKF";
    const dest = slots[ 1 ] || "BIRK";
    const extras = [slots[ 2 ], slots[ 3 ]].filter(c => c.length === 4).join(" ");

    if (state.selectedSlots.length === 1) {
      for (let i = 0; i < 4; i++) {
        if (slots[i].length === 4 && slots[i] !== lastInputs[i]) {
          state.selectedSlots = [i];
          break;
        }
      }
    }
    lastInputs = [...slots];

    const resp = await fetch(`/api/briefing?dep=${dep}&dest=${dest}&extras=${encodeURIComponent(extras)}`);
    state.data = await resp.json();
    if (!state.data.timestamp_ms) state.data.timestamp_ms = Date.now();

    state.selectedSlots = state.selectedSlots.filter(i => slots[i] && slots[i].length === 4 && state.data.airports.includes(slots[i]));
    if (state.selectedSlots.length === 0) state.selectedSlots = [ 1 ];

    render();
  }

  function evaluateRunway(icao, rwyName, hdg) {
    const d = state.data;
    const awos = (d.awos_map || {})[icao];
    const metar = (d.metar_map || {})[icao];
    const snow = (d.snowtam_map || {})[icao];
    const base = awos && (awos.default || Object.values(awos.runways || {})[ 0 ]);
    const rs = (awos && awos.runways && awos.runways[rwyName]) ? awos.runways[rwyName] : base;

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

    return { icao, rwyName, hdg, rs, metar, rd, wsp, wgs, hw, xw, cond, score };
  }

  function buildRunwayCard(ev, showBestBadge) {
    const { icao, rwyName, hdg, rs, metar, rd, wsp, wgs, hw, xw, cond } = ev;
    const xwCol = xw >= 25 ? "var(--red)" : (xw >= 15 ? "var(--amber)" : "var(--green)");
    const dialCol = (xw >= 25 || hw <= -10) ? "var(--red)" : ((xw >= 15 || hw <= -7) ? "var(--amber)" : "var(--green)");
    const wLine = (rd === "CALM" || wsp === 0) ? "CALM" : `${String(rd).padStart(3, "0")}°/${wsp}${wgs ? "G" + wgs : ""}kt`;

    const tVal = (rs && rs.tempAir != null) ? rs.tempAir : (metar && metar.temp != null ? Math.round(metar.temp) : null);
    const dpVal = (metar && metar.dewp != null) ? Math.round(metar.dewp) : null;
    const qnhVal = (metar && metar.altim != null) ? Math.round(metar.altim) : null;

    const line1Parts = [ ];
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
      : (icao.startsWith("BI") ? `<div class="rwy-cond" style="color:var(--green)">RWYCC: 6/6/6</div><div class="rwy-desc">DRY / NO SNOWTAM</div>` : "");
    const arrowDeg = typeof rd === "number" ? (rd - hdg + 360) % 360 : 0;
    const dialHtml = `<div class="wind-dial"><span class="n-lbl">RWY</span><svg width="36" height="36" viewBox="0 0 36 36"><line x1="18" y1="5" x2="18" y2="31" stroke="#475569" stroke-width="3" stroke-linecap="round" />${(typeof rd === "number" && wsp > 0) ? `<g transform="rotate(${arrowDeg} 18 18)"><line x1="18" y1="7" x2="18" y2="27" stroke="${dialCol}" stroke-width="2.5" stroke-linecap="round" /><polygon points="18,30 13.5,22 22.5,22" fill="${dialCol}" /></g>` : `<circle cx="18" cy="18" r="3" fill="var(--muted)" />`}</svg></div>`;
    const badgeHtml = showBestBadge ? `<div class="best-tag">BEST RWY</div>` : "";
    const freqTxt = ((state.data.freq_cache || {})[icao]) || "";

    const card = document.createElement("div");
    card.className = "rwy-card";
    card.innerHTML = `<div class="rwy-top"><div>${badgeHtml}<div class="rwy-name">${rwyName} (${String(hdg).padStart(3, "0")}°)</div><div class="rwy-wind">${wLine}</div><div class="rwy-xw" style="color:${xwCol}">XW: ${xw} kt</div><div class="rwy-hw" style="color:${hw >= 0 ? "#e2e8f0" : "#fb923c"}">${hw >= 0 ? "HW: " + hw + "kt" : "TW: " + Math.abs(hw) + "kt"}</div></div>${dialHtml}</div><div class="rwy-temp">${tempTxt}</div>${condHtml}<div class="rwy-footer"><span class="rwy-freq">${freqTxt}</span><span class="rwy-icao">${icao}</span></div>`;
    return card;
  }

  function formatWindSummary(icao) {
    const d = state.data;
    const awos = (d.awos_map || {})[icao];
    const metar = (d.metar_map || {})[icao];
    const base = awos && (awos.default || Object.values(awos.runways || {})[ 0 ]);
    const wd = base ? base.wdir : (metar ? metar.wdir : null);
    const ws = base ? base.wspd : (metar ? (metar.wspd || 0) : 0);
    const wg = base ? base.wgst : (metar ? metar.wgst : null);
    const wTxt = (wd === "CALM" || ws === 0) ? "CALM" : `${typeof wd === "number" ? String(wd).padStart(3, "0") + "°" : (wd || "VRB")}/${ws}${wg ? "G" + wg : ""}kt`;
    return { wTxt, isAwos: Boolean(base) };
  }

  function render() {
    const d = state.data;
    if (!d) return;
    const slots = getSlotCodes();

    slots.forEach((code, i) => {
      const b = document.getElementById("qBtn" + i);
      if (!b) return;
      b.textContent = code || "----";
      b.disabled = code.length !== 4;
      b.classList.toggle("active-ap", code.length === 4 && state.selectedSlots.includes(i));
    });

    const validIndices = [ 0, 1, 2, 3 ].filter(i => slots[i] && slots[i].length === 4);
    const allBtn = document.getElementById("qBtnAll");
    if (allBtn) {
      allBtn.disabled = validIndices.length <= 1;
      allBtn.classList.toggle("active-ap", validIndices.length > 1 && state.selectedSlots.length >= validIndices.length);
    }

    const activeCodes = state.selectedSlots.map(i => slots[i]).filter(c => c && c.length === 4);
    const isMulti = activeCodes.length > 1;
    const grid = document.getElementById("rwyGrid");
    grid.innerHTML = "";

    if (!isMulti) {
      const t = activeCodes[ 0 ] || d.dest;
      const { wTxt, isAwos } = formatWindSummary(t);
      document.getElementById("windBanner").innerHTML = `${t}: ${wTxt} ${isAwos ? "[ISAVIA AWOS]" : "[METAR]"}`;
      const rwys = (d.runway_cache || {})[t] || [ ];
      rwys.forEach(([rwyName, hdg]) => {
        const ev = evaluateRunway(t, rwyName, hdg);
        grid.appendChild(buildRunwayCard(ev, false));
      });
    } else {
      const bannerParts = activeCodes.map(icao => {
        const { wTxt } = formatWindSummary(icao);
        return `${icao} ${wTxt}`;
      });
      document.getElementById("windBanner").innerHTML = bannerParts.join(" &nbsp;|&nbsp; ");

      activeCodes.forEach(icao => {
        const rwys = (d.runway_cache || {})[icao] || [ ];
        if (!rwys.length) return;
        const evaluated = rwys.map(([rwyName, hdg]) => evaluateRunway(icao, rwyName, hdg));
        evaluated.sort((a, b) => b.score - a.score);
        grid.appendChild(buildRunwayCard(evaluated[ 0 ], true));
      });
    }

    const feed = document.getElementById("feedArea");
    feed.innerHTML = "";
    d.airports.forEach(icao => {
      const m = ((d.metar_map || {})[icao] || {}).rawOb || "No METAR";
      const tf = ((d.taf_map || {})[icao] || {}).rawTAF || "No TAF";
      const s = ((d.snowtam_map || {})[icao] || {}).raw || "";
      const div = document.createElement("div");
      div.className = "feed-card";
      div.innerHTML = `<div class="feed-hdr">${icao}</div><div><span class="lbl">METAR:</span> ${m}</div><div><span class="lbl">TAF:</span> ${tf}</div>${s ? `<div class="snowtam"><span class="lbl">SNOWTAM:</span> ${s}</div>` : ""}`;
      feed.appendChild(div);
    });
    updateStatusBar();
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
      st.innerHTML = "Loading<br>AWOS...";
    }
    try {
      await loadData();
      state.isFetching = false;
      if (state.data) {
        try { localStorage.setItem("iceland_dsp_cache", JSON.stringify(state.data)); } catch (e) {}
        updateStatusBar();
      }
    } catch (err) {
      state.isFetching = false;
      if (state.data) {
        updateStatusBar();
      } else if (st) {
        st.innerHTML = "Waking server<br>(~15s)...";
      }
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
    if (grid && sz) {
      sz.classList.toggle("show", grid.getBoundingClientRect().bottom < 70);
    }
  }, { passive: true });

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("/sw.js").catch(() => {});
  }
</script></body></html>
"""

SW_JS = """
const CACHE_NAME = "iceland-dispatch-v22";
self.addEventListener("install", e => {
  self.skipWaiting();
  e.waitUntil(caches.open(CACHE_NAME).then(c => c.addAll(["/", "/manifest.json"])));
});
self.addEventListener("activate", e => {
  e.waitUntil(self.clients.claim());
});
self.addEventListener("fetch", e => {
  const url = new URL(e.request.url);
  if (url.pathname === "/api/briefing") {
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
    caches.match(e.request).then(cached => {
      const net = fetch(e.request).then(res => {
        const clone = res.clone();
        caches.open(CACHE_NAME).then(c => c.put(e.request, clone));
        return res;
      }).catch(() => cached);
      return cached || net;
    })
  );
});
"""

def make_icon_png(size=512):
    rows = [ ]
    cx = cy = size / 2.0
    r_outer = size * 0.42
    r_inner = size * 0.39
    for y in range(size):
        row = bytearray([ 0 ])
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

ICON_PNG = make_icon_png(512)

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
        {"src": "/icon.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
    ],
})

class MobileHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/icon.png":
            body = ICON_PNG
            self.send_response(200)
            self.send_header("Content-Type", "image/png")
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
        elif parsed.path == "/api/briefing":
            qs = urllib.parse.parse_qs(parsed.query)
            data = build_briefing(
                qs.get("dep", ["BIKF"])[ 0 ],
                qs.get("dest", ["BIRK"])[ 0 ],
                [x for x in re.split(r"[\s,]+", qs.get("extras", ["BIAR BIEG"])[ 0 ]) if x],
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
    port = int(os.environ.get("PORT", 8080))
    ThreadingHTTPServer(("0.0.0.0", port), MobileHandler).serve_forever()


