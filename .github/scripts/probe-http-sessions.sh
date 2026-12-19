#!/usr/bin/env bash
set -euo pipefail

# Probes whether a coordinator-db binary supports stateful HTTP sessions (session_id).
# Exits 0 if supported, 1 if unsupported (older server), or 2 on unexpected startup failure.

binary="${1:?usage: probe-http-sessions.sh <path-to-coordinator-db>}"

tmpdir="$(mktemp -d)"
mkdir -p "$tmpdir/data"
server_pid=""
cleanup() {
  if [ -n "$server_pid" ] && kill -0 "$server_pid" 2>/dev/null; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf "$tmpdir"
}
trap cleanup EXIT

read -r tcp_port http_port < <(python3 -c '
import socket
s1 = socket.socket(); s1.bind(("127.0.0.1", 0))
s2 = socket.socket(); s2.bind(("127.0.0.1", 0))
print(s1.getsockname()[1], s2.getsockname()[1])
s1.close(); s2.close()
')

cat > "$tmpdir/config.xml" <<EOF
<coordinator>
  <http>
    <enabled>true</enabled>
    <host>127.0.0.1</host>
    <port>${http_port}</port>
  </http>
</coordinator>
EOF

"$binary" serve \
  --path "$tmpdir/data" \
  --addr "127.0.0.1:${tcp_port}" \
  --config "$tmpdir/config.xml" \
  >"$tmpdir/server.log" 2>&1 &
server_pid=$!

ready=false
for _ in $(seq 1 100); do
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "coordinator-db exited unexpectedly during probe:" >&2
    cat "$tmpdir/server.log" >&2
    exit 2
  fi
  if curl -fsS -o /dev/null "http://127.0.0.1:${http_port}/ping" 2>/dev/null; then
    ready=true
    break
  fi
  sleep 0.1
done

if [ "$ready" != "true" ]; then
  echo "coordinator-db did not become ready on port ${http_port}:" >&2
  cat "$tmpdir/server.log" >&2
  exit 2
fi

body_file="$tmpdir/response.txt"
http_code="$(curl -sS -o "$body_file" -w '%{http_code}' \
  -X POST "http://127.0.0.1:${http_port}/?session_id=ci_probe" \
  --data-binary 'SELECT 1')"

if [ "$http_code" = "200" ]; then
  echo "HTTP sessions supported by $("$binary" --version)"
  exit 0
fi

echo "HTTP sessions not supported by $("$binary" --version) (HTTP ${http_code}): $(cat "$body_file")" >&2
exit 1
