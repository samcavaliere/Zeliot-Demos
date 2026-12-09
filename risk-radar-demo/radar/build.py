"""Build the Portfolio Risk Radar pages from radar.html.
  python3 radar/build.py
Writes:
  radar/portfolio-risk-radar.html   standalone page, map and snapshot data inlined (open it from disk)
  risk-radar/radar.html.gz          the same page, gzipped, served by the Condense app at /
"""
import gzip, os, urllib.request
here = os.path.dirname(os.path.abspath(__file__))
ATLAS = "https://cdn.jsdelivr.net/npm/us-atlas@3/counties-10m.json"
src = open(os.path.join(here, "radar.html")).read()
atlas_path = os.path.join(here, "data", "counties-10m.json")
if not os.path.exists(atlas_path):
    urllib.request.urlretrieve(ATLAS, atlas_path)
parts = "".join("<script>\n" + open(os.path.join(here, "data", f)).read() + "\n</script>\n" for f in ("snapshot.js", "portfolio.js"))
page = src.replace("<!--DATA-->", "<script>window.TOPO=" + open(atlas_path).read() + ";</script>\n" + parts)
open(os.path.join(here, "portfolio-risk-radar.html"), "w").write(page)
with open(os.path.join(here, "..", "risk-radar", "radar.html.gz"), "wb") as f:
    f.write(gzip.compress(page.encode(), 9, mtime=0))
print("built", len(page))
