#!/usr/bin/env bash
# Idempotent raw-data load: /data (= DATA_DIR mounted read-only in the namenode)
#   -> /citibike/raw/<YYYYMM>/<file>.csv
# Re-running never duplicates: a file already in HDFS with the same byte size is skipped;
# a different size is replaced (-put -f). Nothing is ever deleted except stray CSVs that a
# previous (old) load left directly in /citibike/raw/ (flat layout), which are moved into
# their month folder only if that month folder does not already hold the same file.
# Usage: ./scripts/load_raw_to_hdfs.sh
set -euo pipefail
HDFS="docker exec namenode /opt/hadoop/bin/hdfs dfs"
MONTHS="202501 202502 202503 202504 202505 202506 202507"

if [ "$(docker inspect -f '{{.State.Health.Status}}' namenode 2>/dev/null)" != "healthy" ]; then
  echo "ABORT: namenode container is not running/healthy. Run: docker compose up -d && ./scripts/check_health.sh"; exit 1
fi
echo "== Pre-checks inside namenode =="
n=$(docker exec namenode sh -c 'ls -1 /data/*.csv | wc -l')
jc=$(docker exec namenode sh -c 'ls -1 /data | grep -ci "^JC-" || true')
echo "CSV files visible: $n (expected 29), JC- files: $jc (expected 0)"
[ "$n" -eq 29 ] && [ "$jc" -eq 0 ] || { echo "ABORT: unexpected dataset"; exit 1; }

$HDFS -mkdir -p /citibike/raw /citibike/cleaned /citibike/results
for m in $MONTHS; do $HDFS -mkdir -p "/citibike/raw/$m"; done

# Old flat layout -> move into month folders (no reload needed)
for f in $($HDFS -ls /citibike/raw 2>/dev/null | awk '{print $NF}' | grep -E '/citibike/raw/[0-9]{6}-citibike-tripdata.*\.csv$' || true); do
  b=$(basename "$f"); m=${b:0:6}
  if $HDFS -test -e "/citibike/raw/$m/$b"; then echo "flat duplicate left untouched (resolve manually): $f"
  else $HDFS -mv "$f" "/citibike/raw/$m/$b" && echo "moved $f -> /citibike/raw/$m/"; fi
done

loaded=0; skipped=0
for m in $MONTHS; do
  for f in $(docker exec namenode sh -c "ls -1 /data/$m-*.csv"); do
    b=$(basename "$f")
    local_size=$(docker exec namenode stat -c %s "$f")
    hdfs_size=$($HDFS -stat %b "/citibike/raw/$m/$b" 2>/dev/null || echo -1)
    if [ "$hdfs_size" = "$local_size" ]; then skipped=$((skipped+1)); echo "skip   $m/$b ($local_size B)"
    else $HDFS -put -f "$f" "/citibike/raw/$m/$b"; loaded=$((loaded+1)); echo "loaded $m/$b ($local_size B)"; fi
  done
done
echo "loaded=$loaded skipped=$skipped"

echo "== HDFS listing / sizes =="
$HDFS -ls -R /citibike/raw | grep -c '\.csv$' | sed 's/^/csv files in HDFS: /'
$HDFS -count /citibike/raw
# exact logical bytes (not x replication)
total=$($HDFS -du -s /citibike/raw | awk '{print $1}')
echo "Exact raw bytes in HDFS: $total"
[ "$total" -eq 4903092709 ] && echo "MATCH with reference 4903092709" || echo "DIFFERS from reference 4903092709 -> investigate"
$HDFS -du /citibike/raw
