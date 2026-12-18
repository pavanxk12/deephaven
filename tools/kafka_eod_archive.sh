#!/usr/bin/env bash
# End-of-day archive of hft.marketdata.fo: every message of the day, byte for byte, zstd-compressed.
#
#   ./kafka_eod_archive.sh                 today's messages (from 09:00 IST) -> $OUT_DIR/fo_YYYYMMDD.kcat.zst
#   ./kafka_eod_archive.sh 2026-12-18      that day (only while Kafka still holds it: the topic is cleared daily)
#
# Why raw: the messages are already compact binary Avro, so storing them untouched is lossless (every field, exactly
# as published) and nothing has to be decided now about which columns matter. zstd then takes them down a lot further.
# The schemas the messages point at are saved next to it (fo_YYYYMMDD.schemas.json), so the file can be decoded later
# even if the registry is gone: kafka_archive_read.py turns it into a parquet / DataFrame.
#
# Safe on the live box: kcat only reads (assigned partitions, no consumer group, nothing committed), runs under nice and
# ionice, and stops by itself at the end of the topic (-e). Run it after the close (cron: 50 15 * * 1-5).
#
# File layout (inside the zstd stream), one record per message:
#   <timestamp ms as text>\t<key length as text>\t<key bytes><value length int32 BE><value bytes>
set -euo pipefail

BROKER=${BROKER:-192.168.1.130:9095}
REGISTRY=${REGISTRY:-http://192.168.1.130:8081}
TOPIC=${TOPIC:-hft.marketdata.fo}
OUT_DIR=${OUT_DIR:-/home/pavan/Documents/dev-setup/fo_archive}
LEVEL=${LEVEL:-12}                       # zstd level: 12 is a good size/speed point; 19 is ~10% smaller and much slower

DAY=${1:-$(TZ=Asia/Kolkata date +%F)}
START_MS=$(( $(TZ=Asia/Kolkata date -d "$DAY 09:00" +%s) * 1000 ))
END_MS=$(( $(TZ=Asia/Kolkata date -d "$DAY 23:59:59" +%s) * 1000 ))
STAMP=$(date -d "$DAY" +%Y%m%d)
mkdir -p "$OUT_DIR"
OUT="$OUT_DIR/fo_${STAMP}.kcat.zst"
TMP="$OUT.part"
trap 'rm -f "$TMP"' EXIT

echo "$(date '+%F %T') archiving $TOPIC for $DAY -> $OUT"
nice -n 10 ionice -c 3 kcat -C -b "$BROKER" -t "$TOPIC" -o "s@$START_MS" -o "e@$END_MS" -e -q \
    -X fetch.max.bytes=8388608 \
    -f '%T\t%K\t%k%R%s' \
  | nice -n 10 zstd -q -T2 -"$LEVEL" --long=27 -o "$TMP"
mv "$TMP" "$OUT"
trap - EXIT

# the schemas every message refers to (by id), so the archive decodes without the registry
curl -fsS "$REGISTRY/schemas?deleted=true" -o "$OUT_DIR/fo_${STAMP}.schemas.json" \
  || curl -fsS "$REGISTRY/schemas" -o "$OUT_DIR/fo_${STAMP}.schemas.json"

echo "$(date '+%F %T') done: $(du -h "$OUT" | cut -f1)"
