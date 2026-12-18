"""Score the recorded snapshot with the same rules as the corridor-radar transform
(VAPR brief, Prompt 6) and write it in the /feed shape the page reads.
  python3 page/score.py   ->  page/data/snapshot.json
Input: page/data/compact.json, a live pull of every feed taken Dec 13, 2026 00:46 UTC.
"""
import json, math, os, re
here = os.path.dirname(os.path.abspath(__file__))
C = json.load(open(os.path.join(here, "data", "compact.json")))
G = json.load(open(os.path.join(here, "..", "corridors.json")))
X = json.load(open(os.path.join(here, "data", "extra.json")))  # Canada and Mexico pull, Dec 13 01:02 UTC
AP = G["airports"]

W = {"Blizzard Warning": 35, "Ice Storm Warning": 35, "Hurricane Warning": 35, "Tornado Warning": 30,
     "Winter Storm Warning": 25, "Tropical Storm Warning": 25, "Lake Effect Snow Warning": 25,
     "Flash Flood Warning": 20, "Dust Storm Warning": 20, "Flood Warning": 15, "High Wind Warning": 15,
     "Severe Thunderstorm Warning": 12, "Freezing Rain Advisory": 12, "Freezing Fog Advisory": 10,
     "Dense Fog Advisory": 10, "Winter Weather Advisory": 10, "Winter Storm Watch": 8,
     "Extreme Cold Warning": 8, "Wind Advisory": 5}
# Environment Canada names mapped onto the same weights
EC_W = {"blizzard warning": 35, "freezing rain warning": 35, "snowfall warning": 25, "snow squall warning": 25,
        "winter storm warning": 25, "rainfall warning": 15, "wind warning": 15, "fog advisory": 10, "freezing drizzle advisory": 12,
        "winter storm watch": 8, "snow squall watch": 8, "extreme cold warning": 8}
SHORT = {"Northeast Regional": "NE Regional"}


def xy(lon, lat, lat0):
    return (lon * 111.32 * math.cos(math.radians(lat0)), lat * 110.57)


def dseg(p, a, b):
    dx, dy = b[0] - a[0], b[1] - a[1]
    L = dx * dx + dy * dy
    t = max(0, min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / L)) if L else 0
    return math.hypot(a[0] + t * dx - p[0], a[1] + t * dy - p[1])


def pip(x, y, poly):
    c = False
    j = len(poly) - 1
    for i in range(len(poly)):
        xi, yi = poly[i]; xj, yj = poly[j]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            c = not c
        j = i
    return c


def inside(c, lon, lat):
    cl = c["centerline"]; P = xy(lon, lat, lat)
    if len(cl) == 1:
        A = xy(cl[0][0], cl[0][1], lat)
        return math.hypot(P[0] - A[0], P[1] - A[1]) <= c["buffer_km"]
    for a, b in zip(cl, cl[1:]):
        if dseg(P, xy(a[0], a[1], lat), xy(b[0], b[1], lat)) <= c["buffer_km"]:
            return True
    return c["id"] == "tx-triangle" and pip(lon, lat, cl)


# normalise inputs
alerts = [{"id": f"nws{i}", "source": "nws", "event": a[0], "county_fips": a[1].split(), "ends": a[2], "office": "NWS " + a[3]} for i, a in enumerate(C["A"])]
alerts += [{"id": f"ec{i}", "source": "ec", "event": a[0][:1].upper() + a[0][1:], "weight": EC_W.get(a[0], 2), "county_fips": [], "polygon": a[4],
            "ends": a[3], "office": f"Environment Canada, {a[1]} {a[2]}"} for i, a in enumerate(X["EC"])]
met = {m[0]: {"flight_category": m[1], "wx": m[2], "gust_kt": m[3]} for m in C["M"] + X["M"]}
faa = {f["airport"]: f for f in C["F"]}
trains = [{"id": t[0], "source": "amtrak", "train": t[0].split("-")[0], "route": t[1], "lat": t[2], "lon": t[3], "minutes_late": t[4]} for t in C["T"]]
trains += [{"id": t[0], "source": "via", "train": t[0][3:], "route": t[1], "lat": t[2], "lon": t[3], "minutes_late": t[4]} for t in X["VIA"]]
roads = [{"id": f"{r[0]}:{i}", "feed": r[0], "road": r[1].strip(), "impact": "all-lanes-closed" if r[2] == "a" else "some-lanes-closed",
          "interstate": bool(re.match(r"^I[- ]?\d", r[1])), "lat": r[3], "lon": r[4], "description": r[5].strip()} for i, r in enumerate(C["R"] + X["BC"])]
for r in roads:
    r["source"] = "drivebc" if r["feed"] == "drivebc" else "wzdx"
    if re.match(r"^(Highway 1|Hwy 401|Highway 401)$", r["road"]): r["interstate"] = True


def ap_status(code):
    f = faa.get(code)
    if not f: return "normal"
    if f.get("closed"): return "closed"
    if f.get("ground_stop"): return "ground_stop"
    if f.get("ground_delay_avg_min"): return "ground_delay"
    if f.get("delay_max"): return "delay"
    return "normal"


out = []
for c in G["corridors"]:
    fips = set(c["county_fips"]); drivers = []
    # weather
    ws = []
    seen = set()
    for a in alerts:
        hit = bool(fips & set(a["county_fips"]))
        if not hit and a.get("polygon"):
            hit = any(inside(c, x, y) for x, y in a["polygon"]) or any(pip(x, y, a["polygon"]) for x, y in c["centerline"])
        if hit:
            key = (a["event"], a["office"])
            if key in seen: continue
            seen.add(key)
            w = a.get("weight") or W.get(a["event"], 2); ws.append(w)
            drivers.append({"mode": "weather", "label": f"{a['event']}, {a['office']}", "points": w})
    ws.sort(reverse=True)
    weather = min(35, (ws[0] + 0.25 * sum(ws[1:])) if ws else 0)
    # air
    air = 0
    for code in c["airports"]:
        f = faa.get(code); m = met.get(code, {}); pts = 0; why = []
        if f:
            if f.get("ground_stop"): pts += 12; why.append("ground stop")
            if f.get("ground_delay_avg_min"):
                pts += 8 + f["ground_delay_avg_min"] / 15; why.append(f"ground delay program, avg {f['ground_delay_avg_min']} min")
            if f.get("closed"): pts += 10; why.append("closed")
            if f.get("delay_max"): pts += min(6, f["delay_max"] / 15); why.append(f"delays up to {f['delay_max']} min")
        cat = m.get("flight_category")
        if cat == "LIFR": pts += 4; why.append("LIFR")
        if cat == "IFR": pts += 2; why.append("IFR")
        wx = m.get("wx") or ""
        if re.search(r"FZRA|FZDZ|\+SN|BLSN|TS", wx): pts += 3; why.append(wx)
        if (m.get("gust_kt") or 0) > 35: pts += 2; why.append(f"gusts {m['gust_kt']} kt")
        if pts:
            air += pts
            drivers.append({"mode": "air", "label": f"{code[1:]}: {', '.join(why)}", "points": round(pts, 1), "lat": AP[code]["lat"], "lon": AP[code]["lon"]})
    air = min(30, air)
    # rail
    tin = [t for t in trains if inside(c, t["lon"], t["lat"])]
    rail = 0
    if tin:
        rail = sum(t["minutes_late"] for t in tin) / len(tin) / 3 + 3 * sum(1 for t in tin if t["minutes_late"] >= 60)
        for t in sorted(tin, key=lambda t: -t["minutes_late"])[:3]:
            if t["minutes_late"] >= 30:
                drivers.append({"mode": "rail", "label": f"Train {t['train']} {SHORT.get(t['route'], t['route'])}, {t['minutes_late']} min late",
                                "points": round(t["minutes_late"] / 3 / len(tin) + (3 if t["minutes_late"] >= 60 else 0), 1), "lat": t["lat"], "lon": t["lon"]})
    rail = min(20, rail)
    # highway
    rin = [r for r in roads if inside(c, r["lon"], r["lat"])]
    hw = 0
    for r in rin:
        p = (5 if r["impact"] == "all-lanes-closed" else 1.5) * (1.5 if r["interstate"] else 1)
        hw += p
    if rin:
        full = sum(1 for r in rin if r["impact"] == "all-lanes-closed")
        drivers.append({"mode": "highway", "label": f"{len(rin)} active lane closures ({full} full), {sum(1 for r in rin if r['interstate'])} on interstates", "points": round(min(15, hw), 1)})
    hw = min(15, hw)
    modes = {"weather": round(weather, 1), "air": round(air, 1), "rail": round(rail, 1), "highway": round(hw, 1)}
    compound = sum(1 for v in modes.values() if v > 0) >= 3
    score = round(min(100, weather + air + rail + hw + (10 if compound else 0)))
    level = "Severe" if score >= 75 else "Disrupted" if score >= 50 else "Watch" if score >= 25 else "Normal"
    drivers.sort(key=lambda d: -d["points"])
    out.append({"id": c["id"], "name": c["name"], "score": score, "level": level, "compound": compound, "modes": modes,
                "drivers": drivers[:5], "boundary": [[round(x, 3), round(y, 3)] for x, y in c["boundary"]],
                "airports": c["airports"]})

airports = []
for code, a in AP.items():
    f = faa.get(code, {}); m = met.get(code, {})
    airports.append({"id": code, "name": a["name"], "lat": a["lat"], "lon": a["lon"], "status": ap_status(code),
                     "flight_category": m.get("flight_category", "VFR"), "delay_max": f.get("ground_delay_max_min") or f.get("delay_max"),
                     "delay_avg": f.get("ground_delay_avg_min"), "trend": f.get("trend"), "wx": m.get("wx"), "gust_kt": m.get("gust_kt"),
                     "reasons": f.get("reasons", []), "corridors": [c["name"] for c in G["corridors"] if code in c["airports"]]})

def corr_of(lon, lat):
    for c in G["corridors"]:
        if inside(c, lon, lat): return c["name"]
    return None
for t in trains: t["corridor"] = corr_of(t["lon"], t["lat"])
for r in roads: r["corridor"] = corr_of(r["lon"], r["lat"])

n_metar, n_faa = 100 + 20, len(C["F"])
snap = {
    "taken": C["taken"], "recorded": True,
    "stats": {"started": C["taken"], "last_scored": C["taken"],
              "events_in": {"nws": len(C["A"]), "ec": X["ECn"], "smn": X["SMNactive"], "metar": n_metar, "faa": n_faa, "amtrak": len(C["T"]), "via": len(X["VIA"]),
                            "wzdx": C["nroads"], "drivebc": len(X["BC"]), "opensky": 0},
              "records_read": {"nws": len(C["A"]), "ec": X["ECn"], "smn": X["SMNn"], "metar": n_metar, "faa": n_faa, "amtrak": len(C["T"]), "via": len(X["VIA"]),
                               "wzdx": sum(C["roadstat"].values()), "drivebc": X["BCn"], "opensky": 0},
              "scores_out": len(out), "feeds": C["roadstat"]},
    "corridors": sorted(out, key=lambda c: -c["score"]),
    "alerts": [{k: a[k] for k in ("source", "event", "county_fips", "polygon", "ends", "office") if k in a} for a in alerts],
    "airports": airports, "trains": trains,
    "roads": roads, "traffic": [],
}
json.dump(snap, open(os.path.join(here, "data", "snapshot.json"), "w"), separators=(",", ":"))
for c in snap["corridors"]:
    print(f"{c['score']:3d} {c['level']:9s} {'C' if c['compound'] else ' '} {c['name']:28s} {c['modes']}  | {c['drivers'][0]['label'] if c['drivers'] else ''}")
print("bytes", os.path.getsize(os.path.join(here, "data", "snapshot.json")))
