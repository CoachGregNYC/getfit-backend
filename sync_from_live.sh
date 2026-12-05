#!/bin/bash
# sync_from_live.sh v2 — pull DEPLOYED bytes into the repo. Never trusts local copies.
#   lambdas: athleteApi, wod, strava, whoop, getPlans, appleAuth (missing ones are skipped with a note)
#   dashboard: reads the real <div>vX.Y.Z</div> marker; athleteApi: reads the docstring version
#   prints what changed vs the last commit so "N files changed" is never a surprise
set -u
REGION="us-east-1"
cd "$(dirname "$0")" || exit 1
mkdir -p lambdas dashboard
fail=0

for FN in getfit-athleteApi getfit-wod getfit-strava getfit-whoop getfit-getPlans getfit-appleAuth; do
  DIR="lambdas/${FN#getfit-}"
  URL=$(aws lambda get-function --function-name "$FN" --region "$REGION" --query 'Code.Location' --output text 2>/dev/null) \
    || { echo "[--] $FN not found in $REGION — skipped"; continue; }
  mkdir -p "$DIR"
  curl -s -o "/tmp/$FN.zip" "$URL" || { echo "[!!] $FN download failed"; fail=1; continue; }
  rm -rf "${DIR:?}"/*; unzip -oq "/tmp/$FN.zip" -d "$DIR"
  MAIN=$(ls "$DIR"/*.py 2>/dev/null | head -1)
  if [ -z "$MAIN" ]; then echo "[!!] $FN has no .py at top level"; fail=1; continue; fi
  if python3 -m py_compile "$MAIN" 2>/dev/null; then
    VER=$(grep -m1 -oE 'API v[0-9][0-9.]*|v[0-9]+\.[0-9]+ \(20[0-9-]+\)|^# .*v[0-9]+\.[0-9]+' "$MAIN" | head -1 | grep -oE 'v[0-9][0-9.]*' | head -1)
    echo "[ok] $FN -> $DIR ($(wc -l < "$MAIN") lines, compiles${VER:+, $VER})"
  else
    echo "[!!] $FN pulled but does not compile"; fail=1
  fi
done

aws s3 cp s3://getfit-coach-446100759389/index.html dashboard/index.html --region "$REGION" --quiet \
  || { echo "ABORT: dashboard pull failed"; exit 1; }
DV=$(grep -o '<div>v[0-9.]*</div>' dashboard/index.html | head -1 | grep -oE 'v[0-9]+(\.[0-9]+)+')
[ -n "$DV" ] && echo "[ok] dashboard -> dashboard/index.html ($DV)" || { echo "[!!] dashboard has no <div>vX.Y.Z</div> marker"; fail=1; }

echo
echo "changes vs last commit:"
git status --porcelain -- lambdas dashboard | sed 's/^/   /'
[ -z "$(git status --porcelain -- lambdas dashboard)" ] && echo "   (none — repo already matches live)"
for f in $(git status --porcelain -- lambdas dashboard | awk '{print $2}'); do
  [ -f "$f" ] && git diff --numstat -- "$f" | awk -v f="$f" '{printf "   %s: +%s -%s lines\n", f, $1, $2}'
done

echo
[ "$fail" = "0" ] && echo "SYNC CLEAN — ready to commit" || echo "SYNC COMPLETED WITH WARNINGS — read above before committing"
