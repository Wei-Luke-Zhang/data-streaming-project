#!/usr/bin/env bash
# Rebuild the GitHub Pages site (docs/) from the local data, then commit and push it.
# Usage: ./update_site.sh            rebuild, commit docs/ and push the current branch
#        ./update_site.sh --no-push  rebuild only
# The site is served from branch wei, folder /docs, and updates about a minute after the push:
#   https://wei-luke-zhang.github.io/data-streaming-project/
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] && { set -a; . ./.env; set +a; }  # local settings, see .env.example
PY="${PY:-python3}"
export PYTHONPATH="$PWD/src"

"$PY" src/page_multi.py --public                       # docs/radar.html (no comment text, no uploader field)
if [ -f out/recordings/spark_run.json ] && [ -f src/build_pages.py ]; then
  "$PY" src/build_pages.py                             # docs/single.html from a recorded Spark run
else
  echo "skip docs/single.html: no recorded run in out/recordings/"
fi

git add docs/
if git diff --cached --quiet -- docs/; then
  echo "site unchanged"
  exit 0
fi
git commit -q -m "Update GitHub Pages site" -- docs/
git log --oneline -1
[ "${1:-}" = "--no-push" ] && { echo "not pushed"; exit 0; }
git push -q origin "$(git branch --show-current)"
echo "pushed; the site updates in about a minute"
