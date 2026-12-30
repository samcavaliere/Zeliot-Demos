#!/usr/bin/env bash
# Makes app-bin and debezium.tar.gz, which the Dockerfile copies. Run it on Linux with Go, Java and python3.
# Debezium Server ships with every sink there is (770 MB). This keeps the jars that are loaded when it reads Postgres
# and writes Kafka (jars.txt). Quarkus also loads a few classes of unused sinks at startup; for their large clients
# only those classes are kept (classes.txt). Both lists come from java -Xlog:class+load.
set -euo pipefail
cd "$(dirname "$0")"; V=3.8.0.Final; W=${W:-$(mktemp -d)}
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o app-bin .
F=debezium-server-dist-$V.tar.gz; U=https://repo1.maven.org/maven2/io/debezium/debezium-server-dist/$V/$F
[ -f "$W/$F" ] || curl -sfL -o "$W/$F" "$U"
[ "$(sha1sum < "$W/$F" | cut -c1-40)" = "$(curl -sf "$U.sha1" | cut -c1-40)" ] || { echo "Checksum mismatch"; exit 1; }
tar xzf "$W/$F" -C "$W"
python3 -I - "$W" <<'P'
import sys, zipfile, os, shutil
w = sys.argv[1]; src = w + '/debezium-server/'; out = w + '/debezium/'
shutil.rmtree(out, ignore_errors=True); os.makedirs(out + 'lib'); os.makedirs(out + 'config')
shutil.copy(src + 'debezium-server-dist-3.8.0.Final-runner.jar', out + 'runner.jar')
keep = set(open('classes.txt').read().split())
for line in open('jars.txt').read().split():
    name, _, part = line.partition(':')
    if not part:
        shutil.copy(src + 'lib/' + name, out + 'lib/' + name); continue
    with zipfile.ZipFile(src + 'lib/' + name) as i, zipfile.ZipFile(out + 'lib/' + name, 'w', zipfile.ZIP_DEFLATED) as o:
        for n in i.namelist():
            if n in keep: o.writestr(n, i.read(n))
P
tar czf debezium.tar.gz --owner=0 --group=0 --sort=name --mtime=2026-01-01 -C "$W" debezium
ls -la app-bin debezium.tar.gz
