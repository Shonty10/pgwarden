#!/bin/bash
set -euo pipefail

if [ -z "$(ls -A "${PGDATA}" 2>/dev/null)" ]; then
    echo "replica: PGDATA is empty, waiting for primary at ${PRIMARY_HOST}..."
    until pg_isready -h "${PRIMARY_HOST}" -p 5432 -U "${REPL_USER}"; do
        sleep 1
    done

    echo "replica: taking base backup from primary..."
    PGPASSWORD="${REPL_PASSWORD}" pg_basebackup \
        -h "${PRIMARY_HOST}" \
        -D "${PGDATA}" \
        -U "${REPL_USER}" \
        -Fp -Xs -P -R

    chmod 0700 "${PGDATA}"
fi

exec docker-entrypoint.sh postgres
