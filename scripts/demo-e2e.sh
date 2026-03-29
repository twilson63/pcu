#!/usr/bin/env bash
set -euo pipefail

STORE="${1:-.pcu-demo-store}"
BASE="${2:-http://127.0.0.1:3000}"

node ./bin/pcu.js init --store "$STORE" --process proc-demo --state '{"count":0}'
node ./bin/pcu.js submit --store "$STORE" --process proc-demo --scheduler-url "$BASE/scheduler" --message demo-msg-1 --data '{"op":"inc","value":1}'
node ./bin/pcu.js step --store "$STORE" --process proc-demo --adapter cu --publish-url "$BASE/publish"
node ./bin/pcu.js publish-checkpoint --store "$STORE" --process proc-demo --publish-url "$BASE/checkpoints"
node ./bin/pcu.js restore-tail --store "$STORE-restored" --checkpoint-url "$BASE/checkpoint" --tail-url "$BASE/tail" --replay
node ./bin/pcu.js status --store "$STORE-restored" --process proc-demo
