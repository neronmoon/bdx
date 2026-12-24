#!/usr/bin/env bash
# Installs the bdx command into ~/.local/bin (uses the project .venv: Python + zstandard).
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p ~/.local/bin
cat > ~/.local/bin/bdx <<EOF
#!/usr/bin/env bash
exec "$ROOT/.venv/bin/python" "$ROOT/client/bdx.py" "\$@"
EOF
chmod +x ~/.local/bin/bdx
echo "installed: ~/.local/bin/bdx"
