#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# live-ring.sh - start a three-node ring on this machine and run a command against it.
#
#   HOARDDB_SERVER_BIN=/tmp/hoarddb-server HOARDDB_CLI_BIN=/tmp/hoarddb \
#       scripts/live-ring.sh -- python -m pytest -q tests/test_ring_live.py
#
# The ring is what unit 14's live test needs: node1 founders the cluster, node2 and node3 are
# admitted with `join`, and every node advertises the driver address this script picked. The
# command is run with
#
#   HOARDDB_LIVE_ADDRS          the three driver addresses, comma separated
#   HOARDDB_LIVE_USER           admin
#   HOARDDB_LIVE_PASSWORD       the root password below
#   HOARDDB_LIVE_KNOWN_SERVERS  a file that pins the three keys, so the client trusts and routes
#                               to every member (`host:port <64 hex>` per line, the client's format)
#   HOARDDB_LIVE_RING_DIR       the work directory, for a server log when something goes wrong
#
# and the three servers are stopped when the command ends, whatever its status and whether this
# script is interrupted. Every server is one this script started; no other process is signalled.
#
# Requirements: bash 4, python3 (only to pick free ports), and the two binaries built from the
# tree:
#
#   (cd ../../hoardDB && go build -o /tmp/hoarddb-server ./cmd/server && go build -o /tmp/hoarddb ./cmd/cli)
#
# Environment: HOARDDB_LIVE_PYTHON picks the python3 used for the port pick (the test venv's
# python works); HOARDDB_LIVE_START_SECONDS (default 60) bounds each wait.
set -uo pipefail

usage() { sed -n '2,/^set -uo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; }

if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
    usage
    exit 0
fi
if [ "${1:-}" != "--" ]; then
    usage >&2
    exit 2
fi
shift
[ $# -gt 0 ] || { echo "live-ring: the command to run goes after --" >&2; exit 2; }

die() { echo "live-ring: $*" >&2; exit 2; }

[ -n "${HOARDDB_SERVER_BIN:-}" ] ||
    die "HOARDDB_SERVER_BIN is not set: build the server with (cd hoardDB && go build -o /tmp/hoarddb-server ./cmd/server)"
[ -n "${HOARDDB_CLI_BIN:-}" ] ||
    die "HOARDDB_CLI_BIN is not set: build the CLI with (cd hoardDB && go build -o /tmp/hoarddb ./cmd/cli)"
[ -x "$HOARDDB_SERVER_BIN" ] || die "HOARDDB_SERVER_BIN=$HOARDDB_SERVER_BIN is not an executable"
[ -x "$HOARDDB_CLI_BIN" ] || die "HOARDDB_CLI_BIN=$HOARDDB_CLI_BIN is not an executable"
server=$(realpath "$HOARDDB_SERVER_BIN")
client=$(realpath "$HOARDDB_CLI_BIN")
PYTHON=${HOARDDB_LIVE_PYTHON:-python3}
command -v "$PYTHON" >/dev/null || die "$PYTHON is not on PATH: set HOARDDB_LIVE_PYTHON to a python3"
start_seconds=${HOARDDB_LIVE_START_SECONDS:-60}

# The ring's account. A cluster's first administrator is made from this on node1's first start;
# the server refuses a root password under 12 characters.
password='live-ring-password-4c1f'

# The loopback address, resolved here so no address is written into the script.
host=$("$PYTHON" -c 'import socket; print(socket.gethostbyname("localhost"))') ||
    die "resolving localhost failed"

# Nine free ports: a cluster listener and the node-to-node listener one above it for each node,
# and a driver listener for each. The sockets are held open until all nine are chosen, so the
# three nodes cannot be handed two of the same one.
ports=$(HOST="$host" "$PYTHON" - <<'PY'
import os
import socket

HOST = os.environ["HOST"]

held = []
try:
    def free_one():
        sock = socket.socket()
        sock.bind((HOST, 0))
        held.append(sock)
        return sock.getsockname()[1]

    def free_pair():
        for _ in range(100):
            peer = free_one()
            try:
                above = socket.socket()
                above.bind((HOST, peer + 1))
            except OSError:
                continue
            held.append(above)
            return peer
        raise SystemExit("no free pair of ports")

    peers = [free_pair() for _ in range(3)]
    drivers = [free_one() for _ in range(3)]
    print(" ".join(str(port) for port in [*peers, *drivers]))
finally:
    for sock in held:
        sock.close()
PY
) || die "picking free ports failed"
read -r peer1 peer2 peer3 driver1 driver2 driver3 <<<"$ports"
[ -n "${driver3:-}" ] || die "picking free ports printed $ports, which is not six ports"

dir=$(mktemp -d "${TMPDIR:-/tmp}/hoarddb-live-ring.XXXXXX") || die "making a work directory failed"
pids=()

cleanup() {
    local pid
    trap - EXIT INT TERM
    for pid in "${pids[@]:-}"; do
        [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null
    done
    for pid in "${pids[@]:-}"; do
        [ -n "$pid" ] && wait "$pid" 2>/dev/null
    done
}
trap cleanup EXIT INT TERM

# The node's own home, so nothing it writes meets another node's or the caller's.
start_node() { # ID CLUSTER_PORT DRIVER_PORT SEEDS
    local id=$1 peer=$2 driver=$3 seeds=$4 home="$dir/$1"
    mkdir -p "$home"
    env -i PATH="$PATH" HOME="$home" \
        HOARDDB_DATA_DIR="$home/data" \
        HOARDDB_NODE_ID="$id" \
        HOARDDB_LISTEN="$host:$peer" \
        HOARDDB_CLUSTER_LISTEN="$host:$peer" \
        HOARDDB_TCP_LISTEN="$host:$driver" \
        HOARDDB_TCP_ADVERTISE="$host:$driver" \
        HOARDDB_CLUSTER_ENABLED=true \
        HOARDDB_METRICS_ENABLED=false \
        HOARDDB_AUDIT_ENABLED=false \
        HOARDDB_ROOT_PASSWORD="$password" \
        ${seeds:+HOARDDB_SEED_NODES="$seeds"} \
        ${identity:+HOARDDB_CLUSTER_IDENTITY="$identity"} \
        "$server" >>"$home/server.log" 2>&1 &
    pids+=("$!")
}

# await_log ID PATTERN: waits until the node's log holds a line the pattern matches.
await_log() { # ID PATTERN
    local log="$dir/$1/server.log" waited=0
    while [ "$waited" -lt "$((start_seconds * 10))" ]; do
        grep -q -- "$2" "$log" 2>/dev/null && return 0
        sleep 0.1
        waited=$((waited + 1))
    done
    return 1
}

open_field() { # ID FIELD -> the value of "FIELD":"..." on the node's start-up line
    # The start-up line is the one that prints the node's own key and the cluster's identity; a
    # later line that names a key may be about a peer, so nothing else is read.
    grep '"msg":"entry-ring node open"' "$dir/$1/server.log" | head -1 |
        grep -o "\"$2\":\"[^\"]*\"" | head -1 | cut -d'"' -f4
}

cli() { # statements on stdin, through node1's driver port
    env -i PATH="$PATH" HOME="$dir/cli" HOARDDB_ROOT_PASSWORD="$password" \
        "$client" -address "$host:$driver1" -insecure -user admin 2>&1 |
        grep -v '^WARNING: TLS\|^Authenticated as\|^Connected to\|^hoardDB CLI\|^Type .help'
}

await_nodes_active() { # MEMBER...
    local waited=0 out state member
    while [ "$waited" -lt "$((start_seconds * 2))" ]; do
        out=$(printf 'nodes\n' | cli)
        state=0
        for member in "$@"; do
            grep -qE "^$member +active " <<<"$out" || state=1
        done
        [ "$state" -eq 0 ] && return 0
        sleep 0.5
        waited=$((waited + 1))
    done
    echo "$out" >&2
    return 1
}

mkdir -p "$dir/cli"
identity=""
start_node node1 "$peer1" "$driver1" ""
await_log node1 'entry-ring node open' ||
    die "node1 did not open; $(tail -3 "$dir/node1/server.log")"
# A founding node prints its cluster identity once the cluster exists. Passing it to the joiners
# is optional for a throwaway ring on this machine, and keeps them from binding another cluster.
identity=$(open_field node1 cluster_identity)
case "$identity" in
    SHA256:*) ;;
    *) identity="" ;;
esac

start_node node2 "$peer2" "$driver2" "node1@$host:$peer1"
start_node node3 "$peer3" "$driver3" "node1@$host:$peer1,node2@$host:$peer2"
for member in node2 node3; do
    await_log "$member" 'entry-ring node open' ||
        die "$member did not open; $(tail -3 "$dir/$member/server.log")"
done

# `status` answers through node1's driver port, which is also the proof it serves drivers.
serving=0
for _ in $(seq 1 "$((start_seconds * 2))"); do
    if printf 'status\n' | cli | grep -qE '^Serving: +ok$'; then
        serving=1
        break
    fi
    sleep 0.5
done
[ "$serving" -eq 1 ] || die "node1 did not answer 'status' as serving; see $dir/node1/server.log"

join_member() { # ID CLUSTER_PORT
    local member=$1 peer=$2 key out waited=0
    key=$(open_field "$member" key_id)
    case "$key" in
        SHA256:*) ;;
        *) die "$member printed no key id; see $dir/$member/server.log" ;;
    esac
    while [ "$waited" -lt "$((start_seconds * 2))" ]; do
        out=$(printf 'join %s@%s:%s --key-id %s\n' "$member" "$host" "$peer" "$key" | cli)
        grep -q "^Added $member@" <<<"$out" && return 0
        sleep 0.5
        waited=$((waited + 1))
    done
    die "join of $member answered: $out"
}

join_member node2 "$peer2"
join_member node3 "$peer3"
await_nodes_active node1 node2 node3 || die "the three members did not all become active"

# The known-servers file holds one line per member: its driver address and its *raw 32-byte*
# ed25519 key, which is not the SHA256:... digest the server prints (that digest is the hash of
# these 32 bytes). The key comes from the node's own certificate; the digest is checked against
# the start-up line so a changed key format fails here instead of as a trust refusal in the test.
raw_key() { # ID FILE -> the node's raw key in FILE, its 64 hex digits on stdout
    openssl x509 -in "$dir/$1/data/keys/server.crt" -pubkey -noout 2>/dev/null |
        openssl pkey -pubin -outform DER 2>/dev/null | tail -c 32 >"$2"
    od -An -tx1 "$2" | tr -d ' \n'
}

known="$dir/known_servers"
: >"$known"
for member in "node1:$driver1" "node2:$driver2" "node3:$driver3"; do
    id=${member%:*}
    driver=${member#*:}
    raw=$(raw_key "$id" "$dir/$id/raw.key")
    [ "${#raw}" -eq 64 ] ||
        die "$id has no readable key in $dir/$id/data/keys/server.crt; see $dir/$id/server.log"
    digest=$(openssl dgst -sha256 -r "$dir/$id/raw.key" | cut -d' ' -f1)
    printed=$(open_field "$id" key_id)
    [ "SHA256:$digest" = "$printed" ] ||
        die "$id's certificate key hashes to SHA256:$digest and its start-up line says $printed"
    printf '%s:%s %s\n' "$host" "$driver" "$raw" >>"$known"
done
chmod 600 "$known"

echo "live-ring: three nodes in $dir, drivers $host:$driver1,$host:$driver2,$host:$driver3" >&2
echo "live-ring: running: $*" >&2
HOARDDB_LIVE_ADDRS="$host:$driver1,$host:$driver2,$host:$driver3" \
HOARDDB_LIVE_USER=admin \
HOARDDB_LIVE_PASSWORD="$password" \
HOARDDB_LIVE_KNOWN_SERVERS="$known" \
HOARDDB_LIVE_RING_DIR="$dir" \
    "$@"
status=$?
echo "live-ring: the command exited $status" >&2
exit "$status"
