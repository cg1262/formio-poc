#!/usr/bin/env bash
# End-to-end test of the Python scripts against the mock Form.io API.
# Uses a temp folder as the "volume". Run from the poc folder: bash tests/run_local_test.sh
set -euo pipefail
cd "$(dirname "$0")/.."
PORT=8765
export FORMIO_API_KEY=testkey
URL="http://127.0.0.1:$PORT"
LAND="$(mktemp -d)/landing"
python3 tests/mock_formio.py --port $PORT --token testkey & MOCK=$!
trap 'kill $MOCK' EXIT
sleep 1

echo "== create form"; python3 tools/create_form.py --project-url $URL
echo "== create again (should say exists)"; python3 tools/create_form.py --project-url $URL
echo "== reject demo"; python3 tools/generate_submissions.py reject --project-url $URL
echo "== post 40 live submissions"; python3 tools/generate_submissions.py api --project-url $URL --count 40 --delay 0 --seed 1
echo "== contract check (first)"; python3 src/ingest/contract_check.py --project-url $URL --landing-root $LAND
echo "== contract check (no change)"; python3 src/ingest/contract_check.py --project-url $URL --landing-root $LAND
curl -s -X POST -H "x-token: testkey" $URL/_test/add_field >/dev/null
echo "== contract check (after adding a field)"; python3 src/ingest/contract_check.py --project-url $URL --landing-root $LAND
echo "== pull (all)"; python3 src/ingest/pull_submissions.py --project-url $URL --landing-root $LAND --page-size 15
echo "== pull again (nothing new beyond the overlap)"; python3 src/ingest/pull_submissions.py --project-url $URL --landing-root $LAND --page-size 15 --overlap-minutes 0
echo "== post 5 more, pull"; python3 tools/generate_submissions.py api --project-url $URL --count 5 --delay 0 --duplicate-rate 0 >/dev/null
python3 src/ingest/pull_submissions.py --project-url $URL --landing-root $LAND --page-size 15 --overlap-minutes 0
echo "== history files"; python3 tools/generate_submissions.py files --out $LAND/submissions --count 500 --days 120
echo "== landing contents"; find $LAND -type f | sort
echo "LANDING=$LAND"
python3 - "$LAND" <<'PY'
import json,glob,sys
land=sys.argv[1]
live=[json.loads(l) for f in glob.glob(land+'/submissions/formio_fieldvisit_2*.jsonl') for l in open(f)]
ids=[r['_id'] for r in live]
print('live records pulled:',len(live),'unique ids:',len(set(ids)))
assert len(live)==len(set(ids))>=45, 'expected every posted live record once'
snap=sorted(glob.glob(land+'/forms/*.json'))
print('form snapshots:',len(snap))
assert len(snap)==2
print('OK')
PY
