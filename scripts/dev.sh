#!/bin/zsh
# Local test rig: SeaweedFS (S3 API on :8333) plus two proxies sharing one bucket/prefix.
#   scripts/dev.sh start <prefix> [sim_latency_ms]   start/restart both proxies
#   scripts/dev.sh stop                              stop proxies
#   scripts/dev.sh s3                                start SeaweedFS if not running
set -e
cd "${0:A:h}/.."
export AWS_ACCESS_KEY_ID=pgs3local AWS_SECRET_ACCESS_KEY=pgs3localsecret AWS_REGION=us-east-1
export PGS3_S3_ENDPOINT=http://127.0.0.1:8333 PGS3_BUCKET=pgs3-test PGS3_PASSWORD=${PGS3_PASSWORD:-devpass}
BIN=${PGS3_BIN:-./target/release/pgs3}

case "$1" in
  s3)
    if ! curl -s -o /dev/null http://127.0.0.1:8333; then
      mkdir -p .local/sw-data
      nohup ./bin/weed server -dir=.local/sw-data -ip=127.0.0.1 -ip.bind=127.0.0.1 -master.port=9333 \
        -volume.port=8088 -filer -s3 -s3.port=8333 -s3.config=.local/s3.json > .local/weed.log 2>&1 &
      sleep 8
    fi
    AWS_ENDPOINT_URL=$PGS3_S3_ENDPOINT aws s3api head-bucket --bucket pgs3-test 2>/dev/null \
      || AWS_ENDPOINT_URL=$PGS3_S3_ENDPOINT aws s3api create-bucket --bucket pgs3-test >/dev/null
    echo "s3 up"
    ;;
  start)
    pkill -f "pgs3$" 2>/dev/null || true; pkill -f "target/.*/pgs3" 2>/dev/null || true; sleep 0.5
    export PGS3_PREFIX=${2:?prefix} PGS3_SIM_LATENCY_MS=${3:-0}
    PGS3_LISTEN=0.0.0.0:5433 PGS3_PROXY_ID=proxy-a-az1 nohup $BIN > .local/proxy-a.log 2>&1 &
    PGS3_LISTEN=0.0.0.0:5434 PGS3_PROXY_ID=proxy-b-az2 nohup $BIN > .local/proxy-b.log 2>&1 &
    sleep 1.5; grep -h "listening\|Error\|error" .local/proxy-a.log .local/proxy-b.log
    ;;
  stop)
    pkill -f "target/.*/pgs3" 2>/dev/null || true; echo stopped
    ;;
esac
