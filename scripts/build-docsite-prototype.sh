#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DOCS_DIR="$ROOT_DIR/docs"
OUT_DIR="$ROOT_DIR/artifacts"
OUT_ZIP="$OUT_DIR/brr-docs-site-prototype.zip"

cd "$DOCS_DIR"

if [[ ! -d node_modules ]]; then
  npm install
fi

npm run docs:build

mkdir -p "$OUT_DIR"
python - <<'PY'
import pathlib, zipfile
root = pathlib.Path('.vitepress/dist')
out = pathlib.Path('../artifacts/brr-docs-site-prototype.zip')
with zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as zf:
    for p in root.rglob('*'):
        if p.is_file():
            zf.write(p, p.relative_to(root))
print(out)
PY

echo "Prototype archive written to: $OUT_ZIP"
