"""Build the Corridor Disruption Radar page.
  python3 transport-radar/page/score.py    (re-score the recorded snapshot, only if compact.json changed)
  python3 transport-radar/page/build.py
Writes:
  page/corridor-radar.html      standalone page: map + recorded snapshot inlined, polls ./feed for live data
  page/corridor-radar.html.gz   the same page gzipped, for the corridor-radar app to serve at /
"""
import gzip, os
here = os.path.dirname(os.path.abspath(__file__))
atlas = os.path.join(here, "..", "..", "risk-radar-demo", "radar", "data", "counties-10m.json")
src = open(os.path.join(here, "radar.html")).read()
data = ("<script>window.TOPO=" + open(atlas).read() + ";</script>\n<script>window.SNAPSHOT="
        + open(os.path.join(here, "data", "snapshot.json")).read() + ";</script>\n<script>window.NA="
        + open(os.path.join(here, "data", "na-countries.json")).read() + ";</script>\n")
page = src.replace("<!--DATA-->", data)
assert "\u2014" not in src, "no em dashes"
open(os.path.join(here, "corridor-radar.html"), "w").write(page)
with open(os.path.join(here, "corridor-radar.html.gz"), "wb") as f:
    f.write(gzip.compress(page.encode(), 9, mtime=0))
print("built", len(page), "gz", os.path.getsize(os.path.join(here, "corridor-radar.html.gz")))
