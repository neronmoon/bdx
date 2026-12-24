#!/usr/bin/env bash
# Upload a segmented index to Cloudflare R2 and print its public URL.
# Usage: exp/04-r2-segments/upload_r2.sh [INDEX_DIR] [BUCKET]
# Needs R2 enabled on the account and wrangler logged in (npx wrangler login).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DIR="${1:-$ROOT/data/seg/test-260k}"; BUCKET="${2:-bdx-test}"; PREFIX="$(basename "$DIR")"
export WRANGLER_HIDE_BANNER=true
W="npx --yes wrangler"
$W r2 bucket list | grep -q "name: *$BUCKET\b" || $W r2 bucket create "$BUCKET"
for f in "$DIR"/*.bin "$DIR"/*.root.json; do
  [ -e "$f" ] || continue
  $W r2 object put "$BUCKET/$PREFIX/$(basename "$f")" --file "$f" --remote \
    --cache-control "public, max-age=31536000, immutable" >/dev/null
  echo "uploaded $(basename "$f")"
done
# manifest last: segments exist before anything points to them
$W r2 object put "$BUCKET/$PREFIX/manifest.json" --file "$DIR/manifest.json" --remote \
  --content-type application/json --cache-control "public, max-age=10" >/dev/null
echo "uploaded manifest.json"
$W r2 bucket dev-url enable "$BUCKET" -y >/dev/null 2>&1 || true
$W r2 bucket dev-url get "$BUCKET"
