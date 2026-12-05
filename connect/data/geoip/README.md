# GeoIP data for `enrich_geoip`

`connect/processors/geoip.yaml` fills `src_country` / `dst_country` (ISO 3166 alpha-2) and, when the flow reports AS 0, `src_as` / `dst_as` (N7). It reads two MaxMind DB (`.mmdb`) files with the stock `geoip_country` and `geoip_asn` Bloblang methods. Each file is opened once when Connect starts.

| Env var | Default | Meaning |
|---|---|---|
| `GEOIP_COUNTRY_DB` | `/connect/data/gen/geoip-country.mmdb` | Country DB. `database_type` must be one of `GeoLite2-Country`, `GeoIP2-Country`, `GeoLite2-City`, `GeoIP2-Enterprise`, `DBIP-Country-Lite`, `DBIP-City-Lite`. |
| `GEOIP_ASN_DB` | `/connect/data/gen/geoip-asn.mmdb` | ASN DB: `GeoLite2-ASN`, `GeoIP2-ISP` or `DBIP-ASN-Lite (compat=GeoLite2-ASN)`. |
| `GEOIP_DB_EPOCH` | empty: the test DB's epoch | Build time of the DBs in use (unix seconds). Drives `sanzu_enrich_data_age_seconds{processor="geoip"}`. |

Paths are as seen inside the Connect container, where the repo's `connect/` directory is mounted at `/connect`. An empty variable counts as unset. If a file is missing or has a type the reader does not accept, Connect fails at startup: Bento exits, and Redpanda Connect logs the error and never becomes ready.

## Default: synthetic test DBs

> **SYNTHETIC TEST DATA.** The committed DBs are not real GeoIP data. Their countries and AS numbers are made up. The DB description says so too.

- Source: `test-networks.csv`. The format and the coverage rule are documented in its header. It holds:
  - the documentation ranges `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32`, `2a00:1450::/32`, and two /24s inside `3fff::/20` (RFC 9637);
  - one rule line that gives every public IPv4 `/8` a country (real ISO codes, round robin) and a private-use AS number `64512 + n`, so the Docker demo shows countries and ASNs.
- Builder: `connect/data/tools/build_geoip.py` writes:
  - `connect/data/gen/geoip-country.mmdb` (GeoLite2-Country layout)
  - `geoip-asn.mmdb` (GeoLite2-ASN layout)
  - `geoip.blobl` (`map geoip_meta` -> `{"epoch", "entries"}`)
  - `geoip.epoch`
- Refresh: edit the CSV, run `connect/data/build`, commit `connect/data/gen/`, then restart Connect. `connect/data/build --check` fails if `gen/` is stale.

Check a lookup: `python3 connect/data/tools/mmdb.py lookup connect/data/gen/geoip-country.mmdb 198.51.100.7`

## Real data, option 1: DB-IP Lite (free, no account)

```sh
connect/data/geoip/fetch-dbip.sh            # current month, falls back to last month
connect/data/geoip/fetch-dbip.sh 2026-11    # a specific month
```

The script does four things:

1. It downloads `dbip-country-lite-YYYY-MM.mmdb.gz` and `dbip-asn-lite-YYYY-MM.mmdb.gz` from `download.db-ip.com`.
2. It unpacks them into `connect/data/geoip/dbip/`. That directory is gitignored: do not commit the downloaded DBs.
3. It checks each `database_type` with `mmdb.py meta`.
4. It prints the env lines to set, for example:

```
GEOIP_COUNTRY_DB=/connect/data/geoip/dbip/dbip-country-lite.mmdb
GEOIP_ASN_DB=/connect/data/geoip/dbip/dbip-asn-lite.mmdb
GEOIP_DB_EPOCH=1796092673
```

Put those lines in the Connect service's environment and restart Connect. DB-IP publishes a new version each month: re-run the script and restart Connect to refresh.

**Licence and attribution.** The DB-IP Lite databases are licensed under [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/) by [DB-IP](https://db-ip.com). Wherever their data is shown, such as a dashboard, give the attribution "IP Geolocation by DB-IP" with a link to https://db-ip.com.

## Real data, option 2: MaxMind GeoLite2 / GeoIP2

These need a MaxMind account and licence key (GeoLite2 is free after sign-up; GeoIP2 is paid), and MaxMind's licence terms apply.

1. Download the `GeoLite2-Country` (or `GeoIP2-Country`) and `GeoLite2-ASN` (or `GeoIP2-ISP`) `.mmdb` files. Use the MaxMind web UI, their `geoipupdate` tool, or:
   ```sh
   curl -fsSL -o GeoLite2-Country.tar.gz \
     "https://download.maxmind.com/app/geoip_download?edition_id=GeoLite2-Country&license_key=$MAXMIND_LICENSE_KEY&suffix=tar.gz"
   ```
2. Put the files under `connect/data/geoip/` (the `dbip/` directory is already gitignored and works too). Do not commit them.
3. Read the build epoch: `python3 connect/data/tools/mmdb.py meta FILE`, then take `build_epoch`. If the two files differ, use the older one.
4. Set `GEOIP_COUNTRY_DB`, `GEOIP_ASN_DB` and `GEOIP_DB_EPOCH`, then restart Connect.

Refresh by downloading new files, updating `GEOIP_DB_EPOCH` and restarting Connect. MaxMind updates GeoLite2 twice a week.

## What gets looked up

- Special-purpose addresses are never looked up and never flagged: `0/8 10/8 100.64/10 127/8 169.254/16 172.16/12 192.0.0/24 192.168/16 198.18/15 224/4 240/4`, and `::`, `::1`, `fc00::/7`, `fe80::/10`, `ff00::/8`.
- Any other address is looked up in the country DB. It is also looked up in the ASN DB, but only when the flow's own AS for that side is 0.
- The flow gets `geoip` appended to `enrich_missing` (once) in three cases:
  - the country is empty;
  - the AS is still 0;
  - a lookup raised an error, for example invalid address text.

## Cost

These were measured on Redpanda Connect 4.121.0 with 1 pipeline thread and `--cpus 1`, and include the processor's metrics. The cost is mostly the stock lookup methods:
- `geoip_country`: about 17 µs per call with the test DB, and about 25 µs with DB-IP's larger records.
- `geoip_asn`: about 6 µs per call.

| Flow mix | Test DB | DB-IP Lite |
|---|---|---|
| One global side, flow AS 0 (typical) | about 47 µs/flow | about 64 µs/flow |
| Mixed: about 1.75 country and 1.5 ASN lookups per flow | about 64 µs/flow | about 98 µs/flow |
