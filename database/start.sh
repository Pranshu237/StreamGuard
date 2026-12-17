#!/bin/sh
set -eu

# POSTGRES_PASSWORD remains available for installations with an existing volume.
# For a new local stack, keep one generated credential outside the source tree.
if [ -z "${POSTGRES_PASSWORD:-}" ]; then
    file=/run/streamguard/db-password
    if [ ! -s "$file" ]; then
        if [ -s "$PGDATA/PG_VERSION" ]; then
            echo 'Existing PostgreSQL volume found. Restore its password volume or supply POSTGRES_PASSWORD in your local .env.' >&2
            exit 1
        fi
        (umask 077
         cat /proc/sys/kernel/random/uuid > "$file.tmp")
        test -s "$file.tmp"
        # Backend UID 10001 reads the volume read-only. Postgres reads as its own group.
        chown 10001:postgres "$file.tmp"
        chmod 0440 "$file.tmp"
        mv "$file.tmp" "$file"
    fi
    export POSTGRES_PASSWORD_FILE="$file"
fi

exec docker-entrypoint.sh postgres "$@"
