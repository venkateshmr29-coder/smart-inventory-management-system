#!/bin/bash
set -e

cd "$(dirname "$0")"
export PATH="/Users/venkateshmr/.local/node/bin:/usr/local/bin:/opt/homebrew/bin:$PATH"

URL="http://localhost:3000/"

if curl -fsS "http://127.0.0.1:3000/api/health" >/dev/null 2>&1; then
  echo "Smart Inventory Management System is already running at $URL"
  open "$URL"
  exit 0
fi

echo "Starting Smart Inventory Management System at $URL ..."
(sleep 1.5 && open "$URL") &
exec npm start
