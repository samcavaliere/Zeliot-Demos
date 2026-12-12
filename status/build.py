"""Gzip status.html into both transforms, which serve it at /status.
  python3 status/build.py
"""
import gzip, os
here = os.path.dirname(os.path.abspath(__file__))
page = open(os.path.join(here, "status.html"), "rb").read()
for app in ("risk-radar-demo/risk-radar", "parametric-demo/parametric-trigger"):
    with open(os.path.join(here, "..", app, "status.html.gz"), "wb") as f:
        f.write(gzip.compress(page, 9, mtime=0))
print("built", len(page))
