"""Build the Trigger Monitor pages from param.html.
  python3 monitor/build.py
Writes:
  monitor/parametric-trigger-monitor.html  standalone page, map data inlined (open it from disk)
  parametric-trigger/monitor.html.gz       the same page, gzipped, served by the Condense app
"""
import gzip, os, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
ATLAS = "https://cdn.jsdelivr.net/npm/us-atlas@3/counties-10m.json"
src = open(os.path.join(here, "param.html")).read()
parts = "".join("<script>\n" + open(os.path.join(here, "data", f)).read() + "\n</script>\n" for f in ("snapshot.js", "metar_snap.js"))
atlas_path = os.path.join(here, "data", "counties-10m.json")
if not os.path.exists(atlas_path):
    urllib.request.urlretrieve(ATLAS, atlas_path)
standalone = src.replace("<!--DATA-->", "<script>window.TOPO=" + open(atlas_path).read() + ";</script>\n" + parts)
open(os.path.join(here, "parametric-trigger-monitor.html"), "w").write(standalone)
# Map data is inlined in the served page too: no blocking download before the map draws.
slim = standalone
with open(os.path.join(here, "..", "parametric-trigger", "monitor.html.gz"), "wb") as f:
    f.write(gzip.compress(slim.encode(), 9, mtime=0))
print("built", len(standalone), len(slim))
