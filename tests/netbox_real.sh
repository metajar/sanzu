#!/usr/bin/env bash
# Opt-in check of the NetBox enrichers against a real NetBox (not part of the
# test suite: it pulls about 400 MB, uses about 1.1 GB of memory and NetBox takes
# several minutes to migrate its database on first start).
#
#   tests/netbox_real.sh
#
# It starts NetBox (netbox-docker images), seeds two devices with interfaces
# through the REST API, runs the live Go test (enrichers/netbox/real_test.go,
# with a v2 and a v1 token) and lists netbox_device and netbox_interface with
# sanzu-enrich. Everything it starts is removed on exit (KEEP=1 keeps it).
# Needs docker, curl, python3 and go.
set -euo pipefail
cd "$(dirname "$0")/.."

netbox_image=netboxcommunity/netbox:v4.7.6-5.1.2
postgres_image=postgres:17.6-alpine
redis_image=redis:7.4.5-alpine
name=sanzu-netbox-real-$$

cleanup() {
	[ "${KEEP:-}" = 1 ] && return
	docker rm -f -v "$name-app" "$name-db" "$name-redis" >/dev/null 2>&1 || true
	docker network rm "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create "$name" >/dev/null
docker run -d --name "$name-db" --network "$name" --memory 512m \
	-e POSTGRES_DB=netbox -e POSTGRES_USER=netbox -e POSTGRES_PASSWORD=netbox "$postgres_image" >/dev/null
docker run -d --name "$name-redis" --network "$name" --memory 128m "$redis_image" >/dev/null
# Throwaway secrets: the instance only listens on localhost and is deleted.
docker run -d --name "$name-app" --network "$name" --memory 1536m -p 127.0.0.1::8080 \
	-e DB_HOST="$name-db" -e DB_NAME=netbox -e DB_USER=netbox -e DB_PASSWORD=netbox \
	-e REDIS_HOST="$name-redis" -e REDIS_CACHE_HOST="$name-redis" -e REDIS_CACHE_DATABASE=1 \
	-e SECRET_KEY=throwaway-test-secret-key-0123456789-0123456789-0123 \
	-e API_TOKEN_PEPPER_1=throwaway-test-pepper-0123456789-0123456789-0123456789 \
	-e SKIP_SUPERUSER=false -e SUPERUSER_NAME=admin -e SUPERUSER_EMAIL=admin@example.com \
	-e SUPERUSER_PASSWORD=throwaway-admin-pw-1 \
	"$netbox_image" >/dev/null
url="http://$(docker port "$name-app" 8080 | head -1)"

echo "waiting for NetBox at $url"
start=$SECONDS
until curl -sf -o /dev/null --max-time 10 "$url/login/"; do
	if [ $((SECONDS - start)) -gt "${NETBOX_START_TIMEOUT:-900}" ] || [ -z "$(docker ps -q -f "name=$name-app")" ]; then
		docker logs --tail 40 "$name-app" >&2
		echo "FAIL: NetBox did not start" >&2
		exit 1
	fi
	sleep 5
done
echo "NetBox up after $((SECONDS - start)) s"

# Seed through the API and print "<v2 token> <v1 token>".
read -r token_v2 token_v1 < <(python3 -I - "$url" <<'EOF'
import json, sys, urllib.request

base = sys.argv[1]
auth = {}

def post(path, body, method="POST"):
    req = urllib.request.Request(base + path, json.dumps(body).encode(), method=method,
                                 headers={"Content-Type": "application/json", **auth})
    with urllib.request.urlopen(req, timeout=120) as res:
        return json.load(res)

login = {"username": "admin", "password": "throwaway-admin-pw-1"}
v2 = post("/api/users/tokens/provision/", login)
v2 = "nbt_%s.%s" % (v2["key"], v2["token"])
v1 = post("/api/users/tokens/provision/", {**login, "version": 1})["token"]
auth["Authorization"] = "Bearer " + v2

post("/api/extras/custom-fields/", {"name": "snmp_index", "type": "integer", "object_types": ["dcim.interface"]})
tags = [post("/api/extras/tags/", {"name": n, "slug": n})["id"] for n in ("uplink", "external")]
maker = post("/api/dcim/manufacturers/", {"name": "Acme", "slug": "acme"})["id"]
dtype = post("/api/dcim/device-types/", {"manufacturer": maker, "model": "R1", "slug": "r1"})["id"]
role = post("/api/dcim/device-roles/", {"name": "edge", "slug": "edge"})["id"]
site = post("/api/dcim/sites/", {"name": "north", "slug": "north"})["id"]
tenant = post("/api/tenancy/tenants/", {"name": "blue", "slug": "blue"})["id"]
platform = post("/api/dcim/platforms/", {"name": "junos", "slug": "junos"})["id"]

def device(name, address, family, **extra):
    d = post("/api/dcim/devices/", {"name": name, "device_type": dtype, "role": role, "site": site, **extra})["id"]
    first = post("/api/dcim/interfaces/", {
        "device": d, "name": "GigabitEthernet0/0/1", "type": "1000base-t", "speed": 1000000,
        "description": "transit of " + name, "tags": tags, "custom_fields": {"snmp_index": 1}})["id"]
    post("/api/dcim/interfaces/", {"device": d, "name": "lo0", "type": "virtual", "custom_fields": {"snmp_index": 10}})
    post("/api/dcim/interfaces/", {"device": d, "name": "unnumbered", "type": "virtual"})
    ip = post("/api/ipam/ip-addresses/", {
        "address": address, "assigned_object_type": "dcim.interface", "assigned_object_id": first})["id"]
    post("/api/dcim/devices/%d/" % d, {family: ip}, method="PATCH")

device("edge-a", "192.0.2.1/24", "primary_ip4", tenant=tenant, platform=platform)
device("edge-b", "2001:db8::2/64", "primary_ip6")
print(v2, v1)
EOF
)
[ -n "$token_v1" ] || { echo "FAIL: seeding NetBox" >&2; exit 1; }

cd enrichers
for token in "$token_v2" "$token_v1"; do
	NETBOX_REAL_URL="$url" NETBOX_REAL_TOKEN="$token" go test -count=1 -v -run TestRealNetBox ./netbox/
done
for e in netbox_device netbox_interface; do
	echo "== sanzu-enrich $e list"
	env "SANZU_ENRICH_NETBOX_URL=$url" "SANZU_ENRICH_${e^^}_ENABLED=true" "SANZU_ENRICH_${e^^}_TOKEN=$token_v2" \
		go run ./cmd/sanzu-enrich "$e" list
done
echo PASS
