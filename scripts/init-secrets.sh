#!/usr/bin/env bash
# Generates random credentials into ./secrets (git-ignored, never baked into images).
# Idempotent: existing secrets are kept unless --force is given.
set -euo pipefail
cd "$(dirname "$0")/.."
RABBITMQ_USER=$(grep -E '^RABBITMQ_USER=' .env 2>/dev/null | cut -d= -f2 || true)
RABBITMQ_USER=${RABBITMQ_USER:-pad}

mkdir -p secrets && chmod 700 secrets
gen() { python3 -c 'import secrets; print(secrets.token_urlsafe(24))'; }
write() {  # write <file> <content>
  if [ -f "secrets/$1" ] && [ "${FORCE:-}" != "1" ]; then echo "keep     secrets/$1"; return; fi
  printf '%s\n' "$2" > "secrets/$1"
  chmod 444 "secrets/$1"   # read-only; readable by the non-root user inside the containers
  echo "created  secrets/$1"
}
[ "${1:-}" = "--force" ] && FORCE=1 && rm -f secrets/postgres_password secrets/rabbitmq_password secrets/rabbitmq.conf

write postgres_password "$(gen)"
write rabbitmq_password "$(gen)"
write rabbitmq.conf "default_user = ${RABBITMQ_USER}
default_pass = $(cat secrets/rabbitmq_password)"
