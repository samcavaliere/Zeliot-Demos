"""Build corridors.json: 12 national freight corridors, their boundary polygons (buffered centerlines),
the county FIPS codes inside each boundary, and the airports and Amtrak routes that belong to each.
  python3 transport-radar/make_corridors.py
Counties come from us-atlas counties-10m.json (same file the risk radar uses)."""
import json, math, os
here = os.path.dirname(os.path.abspath(__file__))
topo = json.load(open(os.path.join(here, "..", "risk-radar-demo", "radar", "data", "counties-10m.json")))

C = [
 ("i95-ne", "I-95 Northeast", 40, [(-71.06,42.36),(-71.41,41.82),(-72.93,41.31),(-74.00,40.71),(-74.17,40.74),(-75.16,39.95),(-76.61,39.29),(-77.04,38.91)],
  "KBOS KPVD KBDL KJFK KLGA KEWR KPHL KBWI KDCA KIAD", ["Acela","Northeast Regional","Keystone","Vermonter","Carolinian","Palmetto"]),
 ("i95-se", "I-95 Southeast", 40, [(-77.04,38.91),(-77.44,37.54),(-78.88,35.05),(-79.76,34.20),(-81.10,32.08),(-81.66,30.33),(-81.02,29.21),(-80.05,26.71),(-80.19,25.76)],
  "KRIC KFAY KFLO KSAV KJAX KDAB KPBI KFLL KMIA", ["Silver Meteor","Floridian","Palmetto","Carolinian","Auto Train"]),
 ("i5", "I-5 West Coast", 40, [(-123.12,49.28),(-122.48,48.75),(-122.33,47.61),(-122.44,47.25),(-122.68,45.52),(-123.09,44.05),(-122.87,42.33),(-122.39,40.59),(-121.49,38.58),(-121.29,37.96),(-119.70,35.60),(-118.24,34.05),(-117.16,32.72)],
  "CYVR CYXX KSEA KPDX KEUG KMFR KRDD KSMF KSCK KLAX KBUR KSAN", ["Coast Starlight","Cascades","Amtrak Cascades","Pacific Surfliner","San Joaquins"]),
 ("i10", "I-10 Southern Tier", 40, [(-118.24,34.05),(-116.55,33.83),(-112.07,33.45),(-110.97,32.22),(-106.49,31.76),(-102.88,30.89),(-98.49,29.42),(-95.37,29.76),(-94.10,30.08),(-91.15,30.45),(-90.07,29.95),(-88.04,30.69),(-84.28,30.44),(-81.66,30.33)],
  "KONT KPSP KPHX KTUS KELP KSAT KIAH KHOU KBTR KMSY KMOB KTLH KJAX", ["Sunset Limited"]),
 ("i80", "I-80 Transcontinental", 40, [(-122.27,37.80),(-121.49,38.58),(-119.81,39.53),(-115.76,40.83),(-111.89,40.76),(-109.20,41.59),(-104.82,41.14),(-100.77,41.12),(-95.94,41.26),(-93.61,41.59),(-90.58,41.52),(-87.63,41.88),(-83.54,41.65),(-81.69,41.50),(-80.65,41.10),(-78.44,41.03),(-75.19,40.99),(-74.17,40.74)],
  "KOAK KSFO KSMF KRNO KSLC KCYS KOMA KDSM KMLI KORD KMDW KTOL KCLE KEWR", ["California Zephyr","Lake Shore Limited"]),
 ("i40", "I-40 Central", 40, [(-117.02,34.90),(-114.61,34.85),(-111.65,35.20),(-106.65,35.08),(-101.83,35.22),(-97.52,35.47),(-94.40,35.39),(-92.29,34.75),(-90.05,35.15),(-86.78,36.16),(-83.92,35.96),(-82.55,35.60),(-79.79,36.07),(-78.64,35.78)],
  "KFLG KABQ KAMA KOKC KFSM KLIT KMEM KBNA KTYS KAVL KGSO KRDU", ["Southwest Chief","Piedmont","Carolinian"]),
 ("i35", "I-35 NAFTA Corridor", 40, [(-100.31,25.67),(-99.51,27.50),(-99.51,27.53),(-98.49,29.42),(-97.74,30.27),(-97.15,31.55),(-96.80,32.78),(-97.52,35.47),(-97.34,37.69),(-94.58,39.10),(-93.61,41.59),(-93.27,44.98),(-92.10,46.79)],
  "MMMY MMNL KLRD KSAT KAUS KACT KDFW KDAL KOKC KICT KMCI KDSM KMSP KDLH", ["Texas Eagle","Heartland Flyer"]),
 ("i70", "I-70 Midwest", 40, [(-104.99,39.74),(-99.33,38.88),(-97.61,38.84),(-94.58,39.10),(-92.33,38.95),(-90.20,38.63),(-86.16,39.77),(-83.00,39.96),(-80.72,40.06),(-80.25,40.17),(-78.24,39.99),(-77.72,39.64),(-76.61,39.29)],
  "KDEN KSLN KMCI KCOU KSTL KIND KCMH KPIT KBWI", ["Missouri River Runner","Capitol Limited","Cardinal"]),
 ("i75", "I-75 Great Lakes to Gulf", 40, [(-83.05,42.33),(-83.54,41.65),(-84.19,39.76),(-84.51,39.10),(-84.50,38.04),(-83.92,35.96),(-85.31,35.05),(-84.39,33.75),(-83.63,32.84),(-83.28,30.83),(-82.46,27.95),(-81.87,26.64),(-80.19,25.76)],
  "KDTW KTOL KDAY KCVG KLEX KTYS KCHA KATL KMCN KVLD KTPA KRSW", ["Floridian","Silver Star"]),
 ("i90-94", "I-90/94 Northern Tier", 40, [(-122.33,47.61),(-117.43,47.66),(-113.99,46.87),(-112.53,46.00),(-108.50,45.78),(-100.78,46.81),(-96.79,46.88),(-94.16,45.56),(-93.27,44.98),(-89.40,43.07),(-87.91,43.04),(-87.63,41.88)],
  "KSEA KGEG KMSO KBTM KBIL KBIS KFAR KSTC KMSP KMSN KMKE KORD", ["Empire Builder","Hiawatha","Borealis"]),
 ("ca-401", "Hwy 401/20 Windsor to Quebec City", 40, [(-83.03,42.31),(-81.25,42.98),(-80.49,43.45),(-79.38,43.65),(-78.32,44.0),(-76.48,44.23),(-75.0,45.0),(-73.57,45.50),(-72.55,46.35),(-71.21,46.81)],
  "CYQG CYXU CYKF CYYZ CYGK CYUL CYQB", ["Corridor"]),
 ("ca-tcw", "Trans-Canada West", 40, [(-123.12,49.28),(-121.44,49.38),(-120.33,50.67),(-118.20,50.99),(-116.0,51.3),(-114.07,51.05),(-112.5,50.6),(-110.68,50.04),(-107.5,50.3),(-104.62,50.45),(-101.0,49.85),(-97.14,49.90)],
  "CYVR CYXX CYKA CYYC CYXH CYQR CYWG", ["Canadian"]),
 ("mx-57", "Mexico 57 Monterrey to Mexico City", 40, [(-100.31,25.67),(-101.0,25.42),(-100.98,22.15),(-100.39,20.59),(-99.13,19.43)],
  "MMMY MMIO MMSP MMQT MMMX", []),
 ("chi-hub", "Chicago Freight Hub", 80, [(-87.75,41.85)],
  "KORD KMDW KGYY", ["Lincoln Service","Wolverine","Blue Water","Pere Marquette","Illini","Saluki","Illinois Zephyr","Carl Sandburg","City of New Orleans","Cardinal","Capitol Limited","Lake Shore Limited","Southwest Chief","Texas Eagle","California Zephyr","Empire Builder","Hiawatha","Borealis"]),
 ("tx-triangle", "Texas Triangle", 30, [(-96.80,32.78),(-95.37,29.76),(-98.49,29.42),(-97.74,30.27),(-96.80,32.78)],
  "KDFW KDAL KIAH KHOU KSAT KAUS", ["Texas Eagle","Sunset Limited"]),
]

R = 6371.0
def xy(lon, lat, lat0): return (math.radians(lon) * R * math.cos(math.radians(lat0)), math.radians(lat) * R)
def seg_dist(p, a, b):
    ax, ay = a; bx, by = b; px, py = p; dx, dy = bx-ax, by-ay; L = dx*dx+dy*dy
    t = 0 if L == 0 else max(0, min(1, ((px-ax)*dx+(py-ay)*dy)/L))
    return math.hypot(px-(ax+t*dx), py-(ay+t*dy))
def dist_km(lon, lat, pts):
    lat0 = lat; P = xy(lon, lat, lat0); Q = [xy(a, b, lat0) for a, b in pts]
    if len(Q) == 1: return math.hypot(P[0]-Q[0][0], P[1]-Q[0][1])
    return min(seg_dist(P, Q[i], Q[i+1]) for i in range(len(Q)-1))
def inside(lon, lat, ring):
    c = False
    for i in range(len(ring)):
        x1, y1 = ring[i-1]; x2, y2 = ring[i]
        if (y2 > lat) != (y1 > lat) and lon < (x1-x2)*(lat-y2)/(y1-y2)+x2: c = not c
    return c

def buffer_poly(pts, km, n=24):
    """Boundary polygon: union-ish outline made of circles along the line, returned as a convex-free
    'sausage' by offsetting each segment both sides and capping the ends with arcs."""
    if len(pts) == 1:
        lon0, lat0 = pts[0]
        return [[round(lon0 + km/(111.32*math.cos(math.radians(lat0)))*math.cos(2*math.pi*i/n), 4), round(lat0 + km/110.57*math.sin(2*math.pi*i/n), 4)] for i in range(n+1)]
    left, right = [], []
    for i in range(len(pts)):
        lon, lat = pts[i]
        a = pts[max(i-1, 0)]; b = pts[min(i+1, len(pts)-1)]
        kx = 111.32*math.cos(math.radians(lat)); ky = 110.57
        dx, dy = (b[0]-a[0])*kx, (b[1]-a[1])*ky; L = math.hypot(dx, dy) or 1
        nx, ny = -dy/L, dx/L
        left.append([round(lon + nx*km/kx, 4), round(lat + ny*km/ky, 4)])
        right.append([round(lon - nx*km/kx, 4), round(lat - ny*km/ky, 4)])
    ring = left + right[::-1]; ring.append(ring[0]); return ring

# decode counties from topojson
sc, tr = topo["transform"]["scale"], topo["transform"]["translate"]
arcs = []
for arc in topo["arcs"]:
    x = y = 0; out = []
    for dx, dy in arc: x += dx; y += dy; out.append((x*sc[0]+tr[0], y*sc[1]+tr[1]))
    arcs.append(out)
def ring_pts(ids):
    pts = []
    for i in ids: pts.extend(arcs[i] if i >= 0 else arcs[~i][::-1])
    return pts
cent = {}
for g in topo["objects"]["counties"]["geometries"]:
    polys = g["arcs"] if g["type"] == "MultiPolygon" else [g["arcs"]]
    pts = [p for poly in polys for p in ring_pts(poly[0])]
    if pts: cent[g["id"]] = (sum(p[0] for p in pts)/len(pts), sum(p[1] for p in pts)/len(pts))

out = []
for cid, name, km, pts, apts, routes in C:
    closed = cid == "tx-triangle"
    fips = sorted(f for f, (lo, la) in cent.items() if dist_km(lo, la, pts) <= km + 15 or (closed and inside(lo, la, pts)))
    if closed:
        poly = [[round(a, 4), round(b, 4)] for a, b in pts]  # the triangle itself, plus a buffer drawn by the map
        boundary = buffer_poly(pts, km)
    else:
        boundary = buffer_poly(pts, km)
    out.append({"id": cid, "name": name, "buffer_km": km, "centerline": [[a, b] for a, b in pts],
                "boundary": boundary, "airports": apts.split(), "amtrak_routes": routes, "county_fips": fips})
    print(f"{cid:12} {len(fips):4} counties  {len(apts.split()):2} airports")
AP = json.load(open(os.path.join(here, "airports.json")))
json.dump({"version": 1, "airports": {k: {"lon": v[0], "lat": v[1], "name": v[2]} for k, v in sorted(AP.items())}, "note": "Corridor centerlines follow the named interstates through major cities. A point is in a corridor when it is within buffer_km of the centerline (Texas Triangle: also anywhere inside the triangle; Chicago hub: within 80 km of the center).", "corridors": out}, open(os.path.join(here, "corridors.json"), "w"), separators=(",", ":"))
print(os.path.getsize(os.path.join(here, "corridors.json")), "bytes")
