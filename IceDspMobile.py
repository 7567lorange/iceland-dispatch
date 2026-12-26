import urllib.request
import urllib.error
import ssl
import certifi
import json
import os
import re
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

class UmferdinProxyHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        target = "https://flugplan.is" + (self.path if self.path.startswith("/") else "/" + self.path)
        req = urllib.request.Request(target, headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"})
        context = ssl.create_default_context(cafile=certifi.where())
        try:
            with urllib.request.urlopen(req, timeout=12, context=context) as resp:
                data = resp.read()
                ctype = resp.headers.get("Content-Type", "text/html; charset=utf-8")
                if "text/html" in ctype:
                    html = data.decode("utf-8", errors="ignore")
                    base_url = "http://127.0" + ".0.1:18923/"
                    html = html.replace("<head>", f'<head><base href="{base_url}">', 1)
                    data = html.encode("utf-8")               
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.end_headers()
                self.wfile.write(data)
        except Exception as e:
            self.send_response(502)
            self.end_headers()
            self.wfile.write(str(e).encode("utf-8"))

    def log_message(self, format, *args):
        pass

def start_umferdin_proxy():
    server = ThreadingHTTPServer(("127.0.0.1", 18923), UmferdinProxyHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


DEFAULT_DEP = "BIKF"
DEFAULT_DEST = "BIRK"
DEFAULT_EXTRAS = ["BIAR", "BIEG"]
CACHE_FILE = os.path.expanduser("~/.iceland_briefing_cache.json")

FALLBACK_RUNWAYS = {
    "BIKF": [["RWY 01", 360], ["RWY 19", 180], ["RWY 10", 90], ["RWY 28", 270]],
    "BIRK": [["RWY 01", 358], ["RWY 19", 178], ["RWY 13", 118], ["RWY 31", 298]],
    "BIAR": [["RWY 01", 357], ["RWY 19", 177]],
    "BIEG": [["RWY 03", 21], ["RWY 21", 201]],
}

FALLBACK_COORDS = {
    "BIKF": [63.9850, -22.6056],
    "BIRK": [64.1300, -21.9406],
    "BIAR": [65.6600, -18.0728],
    "BIEG": [65.2833, -14.4014],
}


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
    url = "https://avians.is" + "/en/c-preflight-information/snowtam"
    req = urllib.request.Request(url, headers={"User-Agent": "NorthAtlanticBrief/3.0"})
    context = ssl.create_default_context(cafile=certifi.where())
    snowtam_map = {}
    try:
        with urllib.request.urlopen(req, timeout=10, context=context) as resp:
            html = resp.read().decode("utf-8", errors="ignore")
        text = re.sub(r"<[^>]+>", " ", html)
        text = re.sub(r"\s+", " ", text)

        # Match each published SNOWTAM block: SWBIxxxx <ICAO> <TIME> (<BODY>)
        matches = re.finditer(r"(SWBI\d{4}\s+([A-Z]{4})\s+\d{8}\s*\([^)]+\))", text)
        for m in matches:
            full_raw = m.group(1).strip()
            icao = m.group(2).strip()
            runways_parsed = {}

            # Extract each runway report inside the SNOWTAM:
            # <DDHHMM> <RWY_DESIGNATOR> <C/C/C> <COV> <DEPTH> <DESC/DESC/DESC>
            rwy_matches = re.finditer(
                r"\b\d{8}\s+(\d{2}[LRC]?)\s+([0-6X]/[0-6X]/[0-6X])\s+\S+\s+\S+\s+([A-Z0-9 /]+?)(?=\s+(?:\d{2}\s+RWY|\d{8}\s+\d{2}|ALL\s+|REMARK/|RWY\s+\d{2}|\)))",
                full_raw,
            )
            for rm in rwy_matches:
                base_rwy = rm.group(1)  # e.g., "01" or "13"
                codes = rm.group(2)     # e.g., "1/1/1"
                desc_raw = rm.group(3).strip()

                # Simplify surface description (e.g., "ICE/ICE/ICE" -> "ICE")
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

                # Calculate opposite runway end and reverse the 3-third code string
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
        url = "https://iws." + "isavia.is/weather/" + icao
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


def sigmet_intersects_route(sigmet_obj, dep_coord, dest_coord, pad_deg=3.5):
    if not dep_coord or not dest_coord:
        return True
    lat1, lon1 = dep_coord
    lat2, lon2 = dest_coord
    min_lat, max_lat = min(lat1, lat2) - pad_deg, max(lat1, lat2) + pad_deg
    min_lon, max_lon = min(lon1, lon2) - pad_deg, max(lon1, lon2) + pad_deg

    coords = sigmet_obj.get("coords") or []
    poly_lats, poly_lons = [], []
    for pt in coords:
        if isinstance(pt, dict) and "lat" in pt and "lon" in pt:
            try:
                poly_lats.append(float(pt["lat"]))
                poly_lons.append(float(pt["lon"]))
            except (TypeError, ValueError):
                continue

    if not poly_lats or not poly_lons:
        return False
    if max(poly_lats) < min_lat or min(poly_lats) > max_lat:
        return False
    if max(poly_lons) < min_lon or min(poly_lons) > max_lon:
        return False
    return True



import urllib.parse, socket
runway_cache = dict(FALLBACK_RUNWAYS)
coord_cache = dict(FALLBACK_COORDS)

def build_briefing(dep, dest, extras):
    ordered = []
    for code in [dep, dest] + extras:
        c = code.upper().strip()
        if len(c) == 4 and c.isalnum() and c not in ordered:
            ordered.append(c)
    ids_str = ",".join(ordered)
    missing = [a for a in ordered if a not in runway_cache or a not in coord_cache]
    with ThreadPoolExecutor(max_workers=7) as pool:
        f_metar = pool.submit(fetch_json, "metar", {"ids": ids_str})
        f_taf = pool.submit(fetch_json, "taf", {"ids": ids_str})
        f_snow = pool.submit(fetch_isavia_snowtams)
        f_awos = pool.submit(fetch_isavia_awos, ordered)
        f_ap = pool.submit(fetch_json, "airport", {"ids": ",".join(missing)}) if missing else None
        metars, tafs, snowtam_map, awos_map = f_metar.result(), f_taf.result(), f_snow.result(), f_awos.result()
        if f_ap:
            for ap in f_ap.result():
                icao = ap.get("icaoId")
                if not icao: continue
                if ap.get("lat") is not None and ap.get("lon") is not None:
                    coord_cache[icao] = [float(ap["lat"]), float(ap["lon"])]
                parsed = parse_runways_from_airport_data(ap)
                if parsed: runway_cache[icao] = parsed
    return {
        "timestamp": datetime.now(timezone.utc).strftime("%d %b %H:%MZ"),
        "dep": dep, "dest": dest, "airports": ordered,
        "metar_map": {m["icaoId"]: m for m in metars if m.get("icaoId")},
        "taf_map": {t["icaoId"]: t for t in tafs if t.get("icaoId")},
        "snowtam_map": snowtam_map, "awos_map": awos_map, "runway_cache": runway_cache,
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
  .topbar { display:flex; justify-content:space-between; align-items:center; margin-bottom:8px; }
  .title { font-family:"SF Mono",Menlo,monospace; font-weight:800; color:var(--sky); font-size:16px; }
  .status { font-size:12px; color:var(--green); margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; }
  .route-row { display:flex; gap:6px; margin-bottom:12px; }
  .route-row input { background:var(--panel); border:1px solid var(--border); border-radius:8px; color:white; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:15px; padding:8px 6px; text-align:center; text-transform:uppercase; width:62px; flex-shrink:0; }
  #extraInp { flex:1; min-width:0; text-align:left; padding-left:8px; }
  .btn { background:#0284c7; color:white; border:none; border-radius:8px; padding:8px 14px; font-weight:700; font-size:14px; }
  .ap-tabs { display:flex; gap:6px; overflow-x:auto; margin-bottom:10px; }
  .ap-tab { background:var(--panel); border:1px solid var(--border); color:var(--muted); border-radius:8px; padding:8px 14px; font-weight:800; font-size:14px; flex-shrink:0; }
  .ap-tab.active { background:#0284c7; border-color:var(--sky); color:white; }
  .sticky-hdr { position: sticky; top: 0; z-index: 50; background: var(--bg); padding: 8px 12px 6px; margin: 0 -12px 10px; border-bottom: 1px solid var(--border); }
  .wind-banner { background:var(--panel); border-left:4px solid var(--sky); border-radius:6px; padding:8px 10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-weight:700; font-size:13px; }
  .rwy-grid { display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:16px; }
  .rwy-card { background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; font-family:"SF Mono",Menlo,monospace; }
  .rwy-name { font-weight:800; font-size:15px; color:#f8fafc; }
  .rwy-wind { color:var(--sky); font-weight:700; margin-top:3px; font-size:13px; }
  .rwy-xw { font-weight:700; margin-top:2px; font-size:13px; }
  .rwy-hw { margin-top:2px; font-size:12px; }
  .rwy-temp { margin-top:3px; font-size:12px; color:#cbd5e1; }
  .rwy-cond { margin-top:6px; padding-top:6px; border-top:1px dashed var(--border); font-weight:800; font-size:13px; }
  .rwy-desc { font-size:11px; color:var(--muted); margin-top:2px; }
  .quick-links { display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:16px; }
  .qlink { display:block; text-align:center; text-decoration:none; background:#334155; color:white; padding:11px 8px; border-radius:8px; font-weight:700; font-size:14px; }
  .feed-card { background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:10px; margin-bottom:10px; font-family:"SF Mono",Menlo,monospace; font-size:12.5px; line-height:1.45; }
  .feed-hdr { color:var(--sky); font-weight:800; font-size:14px; margin-bottom:4px; }
  .lbl { color:var(--muted); font-weight:700; }
  .snowtam { color:#fde047; margin-top:4px; }
</style></head><body>
  <div class="topbar"><div class="title">ISAVIA DISPATCH MOBILE</div><div style="display:flex;gap:6px;"><button class="btn" onclick="changeZoom(-0.1)">A-</button><button class="btn" onclick="changeZoom(0.1)">A+</button><button class="btn" onclick="safeLoadData()">Refresh</button></div></div>
  <div class="status" id="status">Loading live AWOS &amp; SNOWTAMs...</div>
  <div class="route-row">
    <input id="depInp" value="BIKF" maxlength="4" />
    <input id="destInp" value="BIRK" maxlength="4" />
    <input id="extraInp" value="BIAR BIEG" placeholder="Extra ICAOs" />
    <button class="btn" onclick="safeLoadData()">Go</button>
  </div>
  <div class="sticky-hdr">
    <div class="ap-tabs" id="apTabs"></div>
    <div class="wind-banner" id="windBanner" style="margin-bottom:0;">Fetching wind...</div>
  </div>
  <div class="rwy-grid" id="rwyGrid"></div>
  <div class="quick-links" id="quickLinks"></div>
  <div id="feedArea"></div>
<script>
  let state = { selected: "BIRK", data: null, countdown: 15, zoom: parseFloat(localStorage.getItem("iceland_dsp_zoom") || "1.0") };
  function applyZoom() {
    document.body.style.zoom = state.zoom;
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
    ["Flight Calc", "https://tryout-3gc0.onrender.com"]
  ];
  document.getElementById("quickLinks").innerHTML = links.map(([l, h]) => `<a class="qlink" href="${h}" target="_top">${l}</a>`).join("");

  function codeColor(c) {
    if (!c) return "var(--muted)";
    const min = Math.min(...c.split("/").map(Number).filter(n => !isNaN(n)));
    return min <= 3 ? "var(--red)" : (min === 4 ? "var(--amber)" : "var(--green)");
  }

  async function loadData() {
    const dep = document.getElementById("depInp").value.toUpperCase().trim() || "BIKF";
    const dest = document.getElementById("destInp").value.toUpperCase().trim() || "BIRK";
    const extras = document.getElementById("extraInp").value.toUpperCase().trim();
    const resp = await fetch(`/api/briefing?dep=${dep}&dest=${dest}&extras=${encodeURIComponent(extras)}`);
    state.data = await resp.json();
    if (!state.data.airports.includes(state.selected)) state.selected = state.data.dest;
    render();
  }

  function render() {
    const d = state.data; if (!d) return;
    const tabs = document.getElementById("apTabs"); tabs.innerHTML = "";
    d.airports.forEach(ap => {
      const b = document.createElement("button");
      b.className = "ap-tab" + (ap === state.selected ? " active" : "");
      b.textContent = ap;
      b.onclick = () => { state.selected = ap; render(); };
      tabs.appendChild(b);
    });
    const t = state.selected, awos = (d.awos_map||{})[t], metar = (d.metar_map||{})[t], rwys = (d.runway_cache||{})[t]||[], snow = (d.snowtam_map||{})[t];
    const base = awos && (awos.default || Object.values(awos.runways||{})[0]);
    const wd = base ? base.wdir : (metar ? metar.wdir : null), ws = base ? base.wspd : (metar ? (metar.wspd||0) : 0), wg = base ? base.wgst : (metar ? metar.wgst : null);
    document.getElementById("windBanner").innerHTML = `${t}: ${typeof wd==="number"?String(wd).padStart(3,"0")+"°":(wd||"CALM")} at ${ws}${wg?"G"+wg:""} kt ${base?"[ISAVIA AWOS]":"[METAR]"}`;
    const grid = document.getElementById("rwyGrid"); grid.innerHTML = "";
    rwys.forEach(([rwyName, hdg]) => {
      const rs = (awos && awos.runways && awos.runways[rwyName]) ? awos.runways[rwyName] : base;
      const rd = rs ? rs.wdir : (metar ? metar.wdir : null), wsp = rs ? rs.wspd : (metar ? (metar.wspd||0) : 0), wgs = rs ? rs.wgst : (metar ? metar.wgst : null);
      const eff = wgs || wsp;
      let hw = 0, xw = 0;
      if (typeof rd === "number" && eff > 0) { const rad = (rd - hdg) * Math.PI / 180; hw = Math.round(eff * Math.cos(rad)); xw = Math.round(Math.abs(eff * Math.sin(rad))); }
      const xwCol = xw >= 25 ? "var(--red)" : (xw >= 15 ? "var(--amber)" : "var(--green)");
      const wLine = (rd==="CALM"||wsp===0) ? "CALM" : `${String(rd).padStart(3,"0")}°/${wsp}${wgs?"G"+wgs:""}kt`;
      let tempTxt = rs && rs.tempAir != null ? `Air ${rs.tempAir}°` + (rs.tempSurface != null ? ` | <span style="color:${rs.tempSurface<=0?"var(--sky)":"#cbd5e1"}">Sfc ${rs.tempSurface}°</span>` : "") : (metar && metar.temp != null ? `Temp: ${Math.round(metar.temp)}°C` : "Temp: N/A");
      const cond = snow && snow.runways ? snow.runways[rwyName] : null;
      const condHtml = cond ? `<div class="rwy-cond" style="color:${codeColor(cond.codes)}">RWYCC: ${cond.codes}</div><div class="rwy-desc">${cond.desc}</div>` : (t.startsWith("BI") ? `<div class="rwy-cond" style="color:var(--green)">RWYCC: 6/6/6</div><div class="rwy-desc">DRY / NO SNOWTAM</div>` : "");
      const card = document.createElement("div"); card.className = "rwy-card";
      card.innerHTML = `<div class="rwy-name">${rwyName} (${String(hdg).padStart(3,"0")}°)</div><div class="rwy-wind">${wLine}</div><div class="rwy-xw" style="color:${xwCol}">XW: ${xw} kt</div><div class="rwy-hw" style="color:${hw>=0?"#e2e8f0":"#fb923c"}">${hw>=0?"HW: "+hw+"kt":"TW: "+Math.abs(hw)+"kt"}</div><div class="rwy-temp">${tempTxt}</div>${condHtml}`;
      grid.appendChild(card);
    });
    const feed = document.getElementById("feedArea"); feed.innerHTML = "";
    d.airports.forEach(icao => {
      const m = ((d.metar_map||{})[icao]||{}).rawOb || "No METAR", tf = ((d.taf_map||{})[icao]||{}).rawTAF || "No TAF", s = ((d.snowtam_map||{})[icao]||{}).raw || "";
      const div = document.createElement("div"); div.className = "feed-card";
      div.innerHTML = `<div class="feed-hdr">${icao}</div><div><span class="lbl">METAR:</span> ${m}</div><div><span class="lbl">TAF:</span> ${tf}</div>${s?`<div class="snowtam"><span class="lbl">SNOWTAM:</span> ${s}</div>`:""}`;
      feed.appendChild(div);
    });
  }

  try {
    const saved = localStorage.getItem("iceland_dsp_cache");
    if (saved) { state.data = JSON.parse(saved); render(); }
  } catch (e) {}

  async function safeLoadData() {
    const st = document.getElementById("status");
    if (st) st.textContent = "Refreshing live AWOS...";
    try {
      await loadData();
      if (state.data) {
        try { localStorage.setItem("iceland_dsp_cache", JSON.stringify(state.data)); } catch (e) {}
        document.getElementById("status").textContent = `Updated ${state.data.timestamp} | Next refresh in 15s`;
      }
    } catch (err) {
      if (st) st.textContent = "Waking server (takes ~15s)...";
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
      document.getElementById("status").textContent = `Updated ${state.data.timestamp} | Next refresh in ${state.countdown}s`;
    }
  }, 1000);

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("/sw.js").catch(() => {});
  }
</script></body></html>
"""

SW_JS = """
const CACHE_NAME = "iceland-dispatch-v1";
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

import base64
ICON_PNG = base64.b64decode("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")

MANIFEST_JSON = json.dumps({
    "name": "Iceland Pilot Dispatch",
    "short_name": "Iceland Dispatch",
    "start_url": "/",
    "scope": "/",
    "display": "minimal-ui",
    "launch_handler": {"client_mode": "navigate-existing"},
    "background_color": "#0f172a",
    "theme_color": "#0f172a",
    "icons": [{"src": "/icon.png", "sizes": "any", "type": "image/png", "purpose": "any maskable"}]
})

class MobileHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/icon.png":
            body = ICON_PNG
            self.send_response(200); self.send_header("Content-Type", "image/png"); self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/sw.js":
            body = SW_JS.encode("utf-8")
            self.send_response(200); self.send_header("Content-Type", "application/javascript"); self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/manifest.json":
            body = MANIFEST_JSON.encode("utf-8")
            self.send_response(200); self.send_header("Content-Type", "application/manifest+json"); self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/api/briefing":
            qs = urllib.parse.parse_qs(parsed.query)
            data = build_briefing(qs.get("dep", ["BIKF"])[0], qs.get("dest", ["BIRK"])[0], [x for x in re.split(r"[\s,]+", qs.get("extras", ["BIAR BIEG"])[0]) if x])
            self.send_response(200); self.send_header("Content-Type", "application/json"); self.send_header("Cache-Control", "no-store"); self.end_headers()
            self.wfile.write(json.dumps(data).encode("utf-8"))
        else:
            self.send_response(200); self.send_header("Content-Type", "text/html; charset=utf-8"); self.send_header("Cache-Control", "no-store"); self.end_headers()
            self.wfile.write(MOBILE_HTML.encode("utf-8"))
    def log_message(self, *args): pass

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    ThreadingHTTPServer(("0.0.0.0", port), MobileHandler).serve_forever()
