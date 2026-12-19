#!/usr/bin/env bash
# Called only after release qualification and archive verification.
set -euo pipefail

tag=${1:?expected release tag}
digest=${2:?expected SHA-256}
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ && $digest =~ ^[a-f0-9]{64}$ ]]
archive="pg_trickle-${tag#v}.zip"
url="https://master.pgxn.org/dist/pg_trickle/${tag#v}/$archive"
public=$(mktemp)
trap 'rm -f "$public"' EXIT

check_digest() {
    printf '%s  %s\n' "$digest" "$1" | shasum -a 256 --check
}

status=$(curl -sS -o "$public" -w '%{http_code}' "$url")
case "$status" in
    200) check_digest "$public" ;;
    404)
        : "${PGXN_USERNAME:?missing PGXN username}" "${PGXN_PASSWORD:?missing PGXN password}"
        check_digest "$archive"
        status=$(curl -sS -o /dev/null -w '%{http_code}' \
            --user "$PGXN_USERNAME:$PGXN_PASSWORD" \
            -F "archive=@$archive;type=application/zip" https://manager.pgxn.org/upload)
        echo "PGXN Manager returned HTTP $status"
        [[ "$status" =~ ^(2[0-9][0-9]|302|303)$ ]]
        # Retry only the public download while the mirror catches up.
        curl -fsS --retry 10 --retry-all-errors --retry-delay 15 -o "$public" "$url"
        check_digest "$public" ;;
    *) echo "PGXN lookup failed with HTTP $status" >&2; exit 1 ;;
esac
echo "Verified $url ($digest)"
