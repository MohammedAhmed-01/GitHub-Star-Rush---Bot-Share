#!/bin/sh
# save_fallback.sh - saves a REAL response from the GitHub API into data/recorded/ (your fallback library).
# To replay it without internet:  cp data/recorded/*.json data/input/   (NiFi GetFile reads + removes them)
#
# Use:   sh scripts/save_fallback.sh            (saves 1 file)
#        sh scripts/save_fallback.sh 3          (saves 3 files, 2 minutes apart)
COUNT=${1:-1}
mkdir -p data/recorded
i=1
while [ "$i" -le "$COUNT" ]; do
  FILE="data/recorded/github_events_$(date +%Y%m%d_%H%M%S).json"
  CODE=$(curl -s -o "$FILE" -w '%{http_code}' \
       -H "Accept: application/vnd.github+json" -H "User-Agent: student-github-star-rush" \
       "https://api.github.com/events?per_page=100")
  if [ "$CODE" = "200" ]; then
    echo "Saved $FILE"
    python3 scripts/expected_counts.py "$FILE" 2>/dev/null || true
  else
    echo "GitHub answered HTTP $CODE - nothing saved (rate limit? wait and retry)"
    rm -f "$FILE"
  fi
  if [ "$i" -lt "$COUNT" ]; then sleep 120; fi
  i=$((i + 1))
done