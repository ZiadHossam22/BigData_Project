#!/usr/bin/env bash
# Health check for HDFS + Spark Standalone. Read-only, safe to run any time.
# Usage: ./scripts/check_health.sh
set -u
fail=0
ok()  { echo "  [PASS] $*"; }
bad() { echo "  [FAIL] $*"; fail=1; }

echo "== Containers =="
for c in namenode datanode spark-master spark-worker; do
  st=$(docker inspect -f '{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{else}}nohealth{{end}}' "$c" 2>/dev/null | head -1)
  [ -z "$st" ] && st="missing (run: docker compose up -d)"
  case "$st" in running/healthy) ok "$c $st";; *) bad "$c $st";; esac
done

echo "== Architecture (Apple Silicon: expect aarch64 = native, no emulation) =="
for c in namenode spark-master; do
  echo "  $c: $(docker exec "$c" uname -m)  image platform: $(docker inspect -f '{{.Os}}/{{.Architecture}}' "$(docker inspect -f '{{.Image}}' "$c")")"
done

echo "== HDFS =="
rep=$(docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -report 2>/dev/null)
live=$(echo "$rep" | grep -E "^Live datanodes" | grep -oE '[0-9]+' | head -1)
[ "${live:-0}" -ge 1 ] && ok "live datanodes: $live" || bad "no live datanode"
echo "$rep" | grep -E "Configured Capacity|DFS Used:|DFS Remaining:" | head -3 | sed 's/^/    /'
safe=$(docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode get 2>/dev/null)
echo "$safe" | grep -q OFF && ok "$safe" || bad "$safe"
echo "  Web UI: http://localhost:9870"

echo "== Spark Standalone =="
js=$(curl -s --max-time 5 http://localhost:8080/json/ || true)
if [ -n "$js" ]; then
  echo "$js" | python3 -c '
import json,sys
d=json.load(sys.stdin)
print("  status=%s aliveworkers=%s cores=%s memory_mb=%s" % (d["status"],d["aliveworkers"],d["cores"],d["memory"]))
sys.exit(0 if d["status"]=="ALIVE" and d["aliveworkers"]>=1 else 1)' && ok "master ALIVE with worker(s)" || bad "master/worker not healthy"
else
  bad "cannot reach http://localhost:8080/json/"
fi
echo "  Master UI: http://localhost:8080   Worker UI: http://localhost:8083"

echo "== Docker memory =="
docker stats --no-stream --format '  {{.Name}}: {{.MemUsage}} ({{.MemPerc}})' 2>/dev/null
echo "  Docker VM total: $(docker info --format '{{.MemTotal}}' 2>/dev/null | awk '{printf "%.2f GB", $1/1073741824}')"

[ $fail -eq 0 ] && echo "RESULT: ALL PASS" || echo "RESULT: FAILURES ABOVE"
exit $fail
