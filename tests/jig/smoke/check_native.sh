#!/usr/bin/env bash
# Hadoop finds its native libraries: libhadoop, zlib and OpenSSL.
set -euo pipefail

report=$(hadoop checknative 2>&1 || true)
for library in hadoop zlib openssl; do
  if ! grep -qE "^ *$library: *true" <<<"$report"; then
    echo "$library is not loaded:" >&2
    echo "$report" >&2
    exit 1
  fi
done
