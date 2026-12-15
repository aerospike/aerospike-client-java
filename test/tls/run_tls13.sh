#!/usr/bin/env bash
#
# TLS 1.3 beside TLS 1.2, against a real server.
#
# For each `protocols` setting of the server: generate a CA, a server certificate and two client
# certificates with openssl, start one Aerospike Enterprise container that asks every client for a
# certificate and has access control off, run TestTls13RealServer against it, then remove the
# container. Files live under test/target/tls13 and are regenerated on every run.
#
# The blacklist phase puts one client certificate on the server's cert-blacklist, which the server
# reads again every second (tls-refresh-period 1), so it runs after the other tests.
#
# The server must know TLS 1.3 (protocols TLSv1.3): 8.2.1 or later. This script is not run by CI.
#
# Required environment:
#   AEROSPIKE_IMAGE             Enterprise server image
#   AEROSPIKE_FEATURES_FILE     feature-key file
# Optional environment:
#   TLS13_PORT                  host port mapped to the container TLS port 4333 (default 4450)
#   TLS13_CONTAINER             container name (default aerospike-java8-tls13-real)
#   TLS13_SKIP_BUILD            set to 1 to skip building and installing the client first
#   CONTAINER_ENGINE            docker (default) or podman
#   MAVEN_ARGS                  extra maven arguments, for example -o
#
# Usage: test/tls/run_tls13.sh [run ...]   (no arguments runs every run: tls13 tls12 both)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ROOT_DIR="$(cd "$TEST_DIR/.." && pwd)"
WORK_DIR="$TEST_DIR/target/tls13"
PORT="${TLS13_PORT:-4450}"
CONTAINER="${TLS13_CONTAINER:-aerospike-java8-tls13-real}"
ENGINE="${CONTAINER_ENGINE:-docker}"
TLS_NAME="tls13.example.com"
MVN_ARGS="${MAVEN_ARGS:-}"

die() {
	echo "ERROR: $*" >&2
	exit 2
}

command -v "$ENGINE" >/dev/null 2>&1 || die "$ENGINE CLI not found"
"$ENGINE" info >/dev/null 2>&1 || die "$ENGINE daemon not reachable"
command -v openssl >/dev/null 2>&1 || die "openssl not found"
command -v mvn >/dev/null 2>&1 || die "mvn not found"
[ -n "${AEROSPIKE_IMAGE:-}" ] || die "AEROSPIKE_IMAGE is not set"
[ -n "${AEROSPIKE_FEATURES_FILE:-}" ] || die "AEROSPIKE_FEATURES_FILE is not set"
[ -r "$AEROSPIKE_FEATURES_FILE" ] || die "AEROSPIKE_FEATURES_FILE '$AEROSPIKE_FEATURES_FILE' is not readable"
FEATURES_CONF="$(cd "$(dirname "$AEROSPIKE_FEATURES_FILE")" && pwd)/$(basename "$AEROSPIKE_FEATURES_FILE")"

if "$ENGINE" container inspect "$CONTAINER" >/dev/null 2>&1; then
	die "container $CONTAINER already exists; remove it first"
fi

STARTED=0

# Removes the container, and tries again while it is still there: a removal that fails leaves
# the port taken for the next run.
remove() {
	local i
	for i in 1 2 3 4 5; do
		"$ENGINE" rm -f "$CONTAINER" >/dev/null 2>&1 || true
		"$ENGINE" container inspect "$CONTAINER" >/dev/null 2>&1 || return 0
		sleep 1
	done
	echo "WARNING: container $CONTAINER was not removed" >&2
}

cleanup() {
	[ "$STARTED" = 0 ] || remove
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# name|the server's protocols setting
RUNS=(
	"tls13|TLSv1.3"
	"tls12|TLSv1.2"
	"both|TLSv1.2,+TLSv1.3"
)

if [ $# -gt 0 ]; then
	SELECTED=()
	for want in "$@"; do
		found=0
		for r in "${RUNS[@]}"; do
			if [ "${r%%|*}" = "$want" ]; then
				SELECTED+=("$r")
				found=1
			fi
		done
		[ $found = 1 ] || die "unknown run '$want'"
	done
	RUNS=("${SELECTED[@]}")
fi

if [ "${TLS13_SKIP_BUILD:-0}" != "1" ]; then
	echo "Building and installing the client"
	# shellcheck disable=SC2086
	(cd "$ROOT_DIR" && mvn -q $MVN_ARGS -pl client -am install -DskipTests) || die "client build failed"
fi

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"

# A certificate signed by the run's CA: file stem, subject CN, extensions.
gen_cert() {
	local dir="$1" stem="$2" cn="$3" ext="$4"

	printf '[v3_req]\n%s\n' "$ext" > "$dir/$stem.ext"
	openssl req -newkey rsa:2048 -nodes \
		-keyout "$dir/$stem.key" -out "$dir/$stem.csr" \
		-subj "/CN=$cn" 2>/dev/null
	openssl x509 -req -in "$dir/$stem.csr" \
		-CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
		-out "$dir/$stem.crt" -days 365 -extensions v3_req -extfile "$dir/$stem.ext" 2>/dev/null
	rm -f "$dir/$stem.csr" "$dir/$stem.ext"
}

# A PKCS12 key store for a client certificate, in algorithms every supported JDK reads.
gen_p12() {
	local dir="$1" stem="$2"

	openssl pkcs12 -export -in "$dir/$stem.crt" -inkey "$dir/$stem.key" -certfile "$dir/ca.crt" \
		-name "$stem" -out "$dir/$stem.p12" -passout pass:password \
		-keypbe PBE-SHA1-3DES -certpbe PBE-SHA1-3DES -macalg sha1 2>/dev/null
}

gen_certs() {
	local dir="$1"

	openssl req -x509 -newkey rsa:2048 -nodes \
		-keyout "$dir/ca.key" -out "$dir/ca.crt" -days 365 \
		-subj "/CN=Aerospike-Server-Test-CA" 2>/dev/null
	gen_cert "$dir" server "$TLS_NAME" "subjectAltName = DNS:$TLS_NAME"
	# `client` is the one the test blacklists; `checker` stays accepted.
	gen_cert "$dir" client tls13-client "extendedKeyUsage = clientAuth"
	gen_cert "$dir" checker tls13-checker "extendedKeyUsage = clientAuth"
	gen_p12 "$dir" client
	gen_p12 "$dir" checker
	rm -f "$dir"/*.srl
	printf '# serial numbers of refused client certificates\n' > "$dir/blacklist.txt"
	chmod 644 "$dir"/*
}

write_conf() {
	local dir="$1" protocols="$2"
	cat > "$dir/aerospike.conf" <<EOF
service {
    feature-key-file /etc/aerospike/features.conf
    cluster-name docker
    proto-fd-max 15000
    tls-refresh-period 1
}

logging {
    console {
        context any info
    }
}

network {
    tls $TLS_NAME {
        cert-file /etc/aerospike/tls/server.crt
        key-file  /etc/aerospike/tls/server.key
        ca-file   /etc/aerospike/tls/ca.crt
        protocols $protocols
        cert-blacklist /etc/aerospike/tls/blacklist.txt
    }
    service {
        address any
        port 3000
        tls-port 4333
        tls-authenticate-client any
        tls-name $TLS_NAME
    }
    heartbeat {
        mode mesh
        port 3002
    }
    fabric {
        port 3001
    }
}

namespace test {
    replication-factor 1
    storage-engine memory {
        data-size 1G
    }
}
EOF
}

wait_ready() {
	local i

	for i in $(seq 1 60); do
		if [ "$("$ENGINE" inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null)" != "true" ]; then
			"$ENGINE" logs "$CONTAINER" 2>&1 | tail -30 >&2
			die "container $CONTAINER exited"
		fi
		if "$ENGINE" logs "$CONTAINER" 2>&1 | grep -E "rebalanced:|migrations: complete" >/dev/null; then
			sleep 1
			return 0
		fi
		sleep 1
	done
	"$ENGINE" logs "$CONTAINER" 2>&1 | tail -30 >&2
	die "container $CONTAINER not ready after 60s"
}

SUMMARY=()
FAILED=0

for r in "${RUNS[@]}"; do
	IFS='|' read -r name protocols <<< "$r"
	dir="$WORK_DIR/$name"
	mkdir -p "$dir"

	gen_certs "$dir"
	write_conf "$dir" "$protocols"
	serial="$(openssl x509 -in "$dir/client.crt" -noout -serial | cut -d= -f2)"

	echo
	echo "=== RUN $name (server protocols $protocols)"

	"$ENGINE" run -d --name "$CONTAINER" -p "127.0.0.1:$PORT:4333" --ulimit nofile=15000 \
		-v "$dir:/etc/aerospike/tls:ro" \
		-v "$FEATURES_CONF:/etc/aerospike/features.conf:ro" \
		--entrypoint asd "$AEROSPIKE_IMAGE" --foreground --config-file /etc/aerospike/tls/aerospike.conf >/dev/null
	STARTED=1
	wait_ready

	# The phase that blacklists the client certificate goes last.
	for phase in versions blacklist; do
		log="$dir/test-$phase.log"
		set +e
		# shellcheck disable=SC2086
		(cd "$TEST_DIR" && TLS13_SERVER="$protocols" TLS13_PHASE="$phase" TLS13_DIR="$dir" \
			TLS13_CLIENT_SERIAL="$serial" TLS13_NAME="$TLS_NAME" TLS13_HOST=127.0.0.1 TLS13_PORT="$PORT" \
			TLS13_NAMESPACE=test mvn $MVN_ARGS test -DskipTests=false -DrunSuite='**/TestTls13RealServer.class') \
			> "$log" 2>&1
		rc=$?
		set -e

		grep -E "TLS13-RESULT|TLS13-SAMPLE" "$log" | sed 's/^/  /' || true
		grep -E "^Tests run:" "$log" | tail -1 | sed 's/^/  /' || echo "  no 'Tests run' line"
		grep -E "^[a-zA-Z]+\(com\.aerospike.*(FAILURE|ERROR)|AssertionError" "$log" | head -5 | sed 's/^/  /' || true
		if [ "$rc" -eq 0 ]; then
			status=PASS
		else
			status=FAIL
			FAILED=$((FAILED + 1))
		fi
		SUMMARY+=("$(printf '%-8s %-20s %-10s %s' "$name" "$protocols" "$phase" "$status")")
	done

	"$ENGINE" logs "$CONTAINER" 2>&1 | grep -ci "blacklist" | sed 's/^/  server log lines naming the blacklist: /' || true
	remove
	STARTED=0
done

echo
echo "=== SUMMARY (run, server protocols, phase, status)"
for s in "${SUMMARY[@]}"; do
	echo "$s"
done
echo "failed: $FAILED"

[ $FAILED -eq 0 ]
