# Enrichment data

Sources and compiled data for the Connect enrichment processors (`connect/processors/*.yaml`). How the processors use the data, the refresh workflow, the GeoIP options and the metrics are covered in [docs/enrichment.md](../../docs/enrichment.md).

Refresh: edit a source, run `make enrich-data` (which runs `connect/data/build`), commit `gen/`, then restart Connect. `connect/data/build --check` (part of `make test`) fails when `gen/` is stale.

| Path | What it is |
|---|---|
| `exporters.csv` | Exporter address -> name, site, role, default sampling rate (`enrich_exporter`; the rate is applied only to flows that report 0) |
| `interfaces.csv` | Exporter + ifIndex -> name, description, speed, boundary (`enrich_interface`) |
| `prefixes.csv` | Own prefixes -> name, site, role, tenant (`enrich_prefix`) |
| `geoip/test-networks.csv` | Synthetic GeoIP test data (`enrich_geoip`) |
| `geoip/fetch-dbip.sh`, `geoip/README.md` | Fetch and compile DB-IP Lite into the gitignored `geoip/dbip/`; GeoIP documentation |
| `build` | Runs every `tools/build_*.py`; `--check` verifies `gen/` |
| `tools/build_*.py` | One stdlib builder per source. Each takes `--out DIR` and `--epoch N` and is byte-deterministic. |
| `tools/mmdb.py` | Stdlib MaxMind DB writer and reference reader (`meta`, `lookup` CLI) |
| `tools/geoip_compile.py` | Merges any country DB and ASN DB into the combined GeoIP layout |
| `tools/test_*.py` | Unit tests for the tools (`python3 -m unittest connect/data/tools/test_*.py`) |
| `gen/` | Compiled data, committed: `*.blobl` (literal maps and metadata), `*.mmdb`, and `*.epoch` (build stamps) |
