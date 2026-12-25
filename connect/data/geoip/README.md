# GeoIP data for `enrich_geoip`

`connect/processors/geoip.yaml` fills two things:
- `src_country` / `dst_country` (ISO 3166 alpha-2);
- `src_as` / `dst_as`, only when the flow reports AS 0 (N7).

It reads **one** MaxMind DB (`.mmdb`) file in a combined layout. The file is opened once when Connect starts, and the processor makes **one** stock `geoip_asn` call per global address.

**Combined layout.** The `database_type` is `GeoLite2-ASN`, which the cheap ASN reader accepts. Each record holds:

| Field | Holds |
|---|---|
| `autonomous_system_number` | AS number (0 = unknown) |
| `autonomous_system_organization` | ISO country code (`""` = unknown) |

Space where both are unknown has no record, so a lookup there is a clean miss.

`connect/data/tools/geoip_compile.py` builds this file from any country DB plus any ASN DB.

| Env var | Default | Meaning |
|---|---|---|
| `GEOIP_DB` | `/connect/data/gen/geoip.mmdb` | The combined DB. |
| `GEOIP_DB_EPOCH` | empty: the test DB's epoch, from `gen/geoip.blobl` | Build time of the data (unix seconds). Drives `sanzu_enrich_data_age_seconds{processor="geoip"}`. |

Things to know about these settings:
- Paths are as seen inside the Connect container, where the repo's `connect/` directory is mounted at `/connect`.
- An empty variable counts as unset.
- If the file is missing or is not an mmdb, Connect does **not** stop: in the stack (Redpanda Connect, started with `run --chilled`) it stays ready, `geoip` flags every flow in `enrich_missing` and counts each in `sanzu_enrich_errors_total`, and the other processors carry on; Bento, the compatibility runtime, refuses to start instead (it builds resources eagerly). `make test-enrichment-degraded` proves it per data file, missing and corrupt. A valid mmdb of another type also loads: one whose records lack the ASN fields (e.g. a plain GeoLite2-Country DB) makes every lookup raise an error, so it is counted, not silent.
- **Do not point `GEOIP_DB` at a plain GeoLite2-ASN or DB-IP ASN file.** It would load, but it would report AS organization names as countries. Always run `geoip_compile.py` first.

## geoip_compile.py

```sh
python3 connect/data/tools/geoip_compile.py COUNTRY.mmdb ASN.mmdb OUT.mmdb [--epoch N]
```

**Accepted inputs:**
- Country DB: `GeoLite2-Country`, `GeoIP2-Country`, `GeoLite2-City`, `GeoIP2-Enterprise`, `DBIP-Country-Lite` or `DBIP-City-Lite`. The tool reads its `country.iso_code` field.
- ASN DB: `GeoLite2-ASN`, `GeoIP2-ISP` or `DBIP-ASN-Lite`.

**How it merges:** it walks both search trees in parallel and emits a network wherever either side's record changes. Sibling networks with the same (AS, country) pair are merged. Alias subtrees such as `::ffff:0:0/96`, 2001::/32 and 2002::/16 point at the output's own IPv4 subtree.

**Epoch:** the default is the larger `build_epoch` of the two inputs. The tool prints the epoch on stdout; that is the value for `GEOIP_DB_EPOCH`.

**Cost:** about 4 s and about 230 MB peak RSS for DB-IP Lite (2.0 M networks out).

## Default: synthetic test DB

> **SYNTHETIC TEST DATA.** `connect/data/gen/geoip.mmdb` is not real GeoIP data. Its countries and AS numbers are made up, and the DB description says so too.

**Source:** `test-networks.csv`. Its header documents the format and the coverage rule. It holds:
- the documentation ranges `198.51.100.0/24`, `203.0.113.0/24` and `2001:db8::/32`, and `2a00:1450::/32` (a real, public range);
- two /24s inside `3fff::/20` (RFC 9637);
- one rule line that gives every public IPv4 `/8` a country (real ISO codes, round robin) and a private-use AS number `64512 + n`. This is what lets the Docker demo show countries and ASNs.

**Builder:** `connect/data/tools/build_geoip.py` compiles the CSV into a country DB and an ASN DB in memory. It then merges them with `geoip_compile` and writes three files to `connect/data/gen/`:
- `geoip.mmdb`;
- `geoip.blobl` (`map geoip_meta` -> `{"epoch", "entries"}`);
- `geoip.epoch`.

**Refresh:**
1. Edit the CSV.
2. Run `connect/data/build`.
3. Commit `connect/data/gen/`.
4. Restart Connect.

`connect/data/build --check` fails if `gen/` is stale.

To check a lookup: `python3 connect/data/tools/mmdb.py lookup connect/data/gen/geoip.mmdb 198.51.100.7`

## Real data, option 1: DB-IP Lite (free, no account)

```sh
connect/data/geoip/fetch-dbip.sh            # current month, falls back to last month
connect/data/geoip/fetch-dbip.sh 2026-11    # a specific month
```

The script:
1. downloads `dbip-country-lite-YYYY-MM.mmdb.gz` and `dbip-asn-lite-YYYY-MM.mmdb.gz` from `download.db-ip.com`;
2. unpacks them into `connect/data/geoip/dbip/`, which is gitignored (do not commit anything from it);
3. checks each `database_type` with `mmdb.py meta`;
4. compiles `dbip/geoip.mmdb` with `geoip_compile.py`;
5. prints the env lines to set, for example:

```
GEOIP_DB=/connect/data/geoip/dbip/geoip.mmdb
GEOIP_DB_EPOCH=1796092981
```

Put those lines in `./.env` and run `make up`, which recreates Connect (a plain restart keeps the old environment). DB-IP publishes new files monthly; to refresh, re-run the script, update `GEOIP_DB_EPOCH` and run `make up`.

**Licence and attribution.** The DB-IP Lite databases are licensed by [DB-IP](https://db-ip.com) under [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/). The compiled `geoip.mmdb` is derived from them, so the same licence applies. Wherever the data is shown, such as on a dashboard, give the attribution "IP Geolocation by DB-IP" with a link to https://db-ip.com.

## Real data, option 2: MaxMind GeoLite2 / GeoIP2

This option needs a MaxMind account and licence key: GeoLite2 is free after sign-up, GeoIP2 is paid. MaxMind's licence terms apply.

1. Download `GeoLite2-Country` (or `GeoIP2-Country`) and `GeoLite2-ASN` (or `GeoIP2-ISP`) as `.mmdb` files. You can use the MaxMind web UI, their `geoipupdate` tool, or curl:
   ```sh
   curl -fsSL -o GeoLite2-Country.tar.gz \
     "https://download.maxmind.com/app/geoip_download?edition_id=GeoLite2-Country&license_key=$MAXMIND_LICENSE_KEY&suffix=tar.gz"
   ```
   Then unpack the `.mmdb` from the tarball. Do the same for `GeoLite2-ASN`.
2. Compile them into the gitignored directory:
   ```sh
   mkdir -p connect/data/geoip/dbip
   python3 connect/data/tools/geoip_compile.py GeoLite2-Country.mmdb GeoLite2-ASN.mmdb \
     connect/data/geoip/dbip/geoip.mmdb      # prints the epoch
   ```
3. Set `GEOIP_DB=/connect/data/geoip/dbip/geoip.mmdb` and set `GEOIP_DB_EPOCH` to the printed epoch, both in `./.env`.
4. Run `make up`, which recreates Connect.

Do not commit the MaxMind files or the compiled DB. MaxMind updates GeoLite2 twice a week. To refresh, download again, compile, update `GEOIP_DB_EPOCH` and run `make up`.

## What gets looked up

**Never looked up and never flagged** (special-purpose addresses):
- IPv4: `0/8 10/8 100.64/10 127/8 169.254/16 172.16/12 192.0.0/24 192.168/16 198.18/15 224/4 240/4`
- IPv6: `::`, `::1`, `fc00::/7`, `fe80::/10`, `ff00::/8`

**Every other address** gets one lookup. The country is always taken from the result. The AS is taken only when the flow's own AS for that side is 0.

**Flagged:** `geoip` is appended to `enrich_missing`, at most once per flow, when any of these holds:
- the country is empty;
- the AS is still 0;
- the lookup raised an error, for example on invalid address text.

## Cost

Measured on Redpanda Connect 4.121.0 with 1 pipeline thread and `--cpus 1`, including the processor's metrics. The numbers are averages of 3 runs on a shared host, so expect about ±15%. One `geoip_asn` call on the combined DB costs about the same as a plain ASN lookup. With separate DBs, a `geoip_country` call alone cost 17-25 µs.

| Flow mix | Test DB | DB-IP Lite (compiled) | Before (two DBs: test / DB-IP) |
|---|---|---|---|
| One global side, flow AS 0 (typical) | about 25 µs/flow | about 33 µs/flow | 47 / 64 µs |
| Both sides global in 3 of 4 flows | about 30 µs/flow | about 47 µs/flow | 64 / 98 µs |
