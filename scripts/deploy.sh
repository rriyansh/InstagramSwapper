
#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo "missing .env - copy .env.example to .env and fill in"
  exit 1
fi

docker compose build
docker compose up -d
docker compose logs -f
