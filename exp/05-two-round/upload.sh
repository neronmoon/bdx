#!/usr/bin/env bash
# Upload a two-round index to R2: data files first (immutable), root.json last (it points to them).
# Usage: exp/05-two-round/upload.sh [INDEX_DIR] [BUCKET]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DIR="${1:-$ROOT/data/two/test-2600k}"; BUCKET="${2:-bdx-test}"; PREFIX="${PREFIX:-two-$(basename "$DIR")}"
export WRANGLER_HIDE_BANNER=true
W="npx --yes wrangler"
for f in "$DIR"/*.bin; do
  case "$(basename "$f")" in docs.*) continue;; esac
  $W r2 object put "$BUCKET/$PREFIX/$(basename "$f")" --file "$f" --remote \
    --cache-control "public, max-age=31536000, immutable" >/dev/null
  echo "uploaded $(basename "$f") $(stat -c %s "$f")"
done
$W r2 object put "$BUCKET/$PREFIX/root.json" --file "$DIR/root.json" --remote \
  --content-type application/json --cache-control "public, max-age=10" >/dev/null
echo "uploaded root.json -> https://bdx.balc.one/$PREFIX/"
