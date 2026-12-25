# Onboarding a flow exporter

Follow this page for every router, switch, firewall or host that sends flows to Sanzu. The dashboards are only correct when every exporter follows the same rules, so do not skip steps, and do not count an exporter in reports until step 4 passes.

**Status.** No real exporter has been tested against this repo yet. The Docker demo sends NetFlow v5 (rate 0, ifIndex 0) and, from `flowgen`, sFlow, NetFlow v9 and IPFIX with real sampling rates (v9/IPFIX via a samplingInterval options record) and ifIndexes, one fixed template per format (PRD T2). The router commands below are the vendors' documented settings, not configurations tested here. Check each one against your platform and software release, and record what you used.

## 1. The rules

| Rule | Value | Why |
|---|---|---|
| Collector address | Docker: the host, UDP `2055` (NetFlow v5/v9, IPFIX) and UDP `6343` (sFlow). Kubernetes: the external IP of Service `<release>-goflow2` (type LoadBalancer, same ports; `goflow2.service` in the Helm values). | goflow2 listens on `netflow://:2055,sflow://:6343` ([goflow2/README.md](../goflow2/README.md)). |
| Export source address | A loopback or other stable address, the same address you put in `exporters.csv`. | Sanzu keys a NetFlow or IPFIX exporter on the UDP source address of the export packets (`exporter_address`); for sFlow it is the [agent address](#arista-eos-sflow). A source that changes with the egress interface splits one router into several unknown exporters. |
| Sample on ingress only | Enable sampling in the **input** direction on every interface you monitor, and never also in the output direction. | goflow2 v2.2.7 records no flow direction. With ingress and egress sampling, each packet is recorded twice with the same in/out interfaces and cannot be told apart, so every total doubles. See "Counting each packet once" in [grafana/dashboards/README.md](../grafana/dashboards/README.md). |
| Active timeout | 60 s or less. | PRD C6. Long flows are reported once per active timeout. The dashboards never bucket finer than the `export_interval` variable (default 60 s); if your exporters use a shorter timeout you may lower it, never set it below the real timeout. |
| Inactive timeout | 15 s. | Short flows are reported soon after they end. |
| Template and options refresh (v9, IPFIX) | 60 s or less, by time. Export the sampler options table. | goflow2 learns templates and the sampling rate from the export stream and keeps them in memory. After a collector restart or a load-balancer re-hash, data is lost or arrives without a rate until the next refresh. |
| Sampling rate | Use one rate per exporter, and write it in `exporters.csv` (step 2) even when the router reports it. | A flow that arrives with no sampling rate gets the rate from the inventory. If neither is known, the flow is counted 1:1 and flagged `sampling` (see [docs/rollups.md](rollups.md)). An unsampled exporter gets rate `1`. |
| AS numbers | Decide peer AS or origin AS for the whole network and configure every exporter the same way. | `src_as`/`dst_as` mean whatever each router exports. |

## 2. Router side, per vendor

Replace `<collector>` with the collector address and `<rate>` with your sampling rate. For each platform, confirm during a pilot: rates reported, timeouts, the export source address goflow2 records, and the ifIndex values.

### Juniper (Junos, inline J-Flow, IPFIX)

```
set services flow-monitoring version-ipfix template SANZU-V4 ipv4-template
set services flow-monitoring version-ipfix template SANZU-V4 flow-active-timeout 60
set services flow-monitoring version-ipfix template SANZU-V4 flow-inactive-timeout 15
set services flow-monitoring version-ipfix template SANZU-V4 template-refresh-rate seconds 60
set services flow-monitoring version-ipfix template SANZU-V4 option-refresh-rate seconds 60
set forwarding-options sampling instance SANZU input rate <rate>
set forwarding-options sampling instance SANZU family inet output flow-server <collector> port 2055
set forwarding-options sampling instance SANZU family inet output flow-server <collector> version-ipfix template SANZU-V4
set forwarding-options sampling instance SANZU family inet output inline-jflow source-address <loopback>
set chassis fpc <slot> sampling-instance SANZU
set interfaces <ifd> unit <n> family inet sampling input
```

Repeat with an `ipv6-template` and `family inet6` for IPv6. Use `sampling input` only, never `output`. Juniper may export per-FPC observation domains from one source address; Sanzu does not store `observation_domain_id` yet, so they are one exporter.

### Cisco IOS XE (Flexible NetFlow, v9)

```
sampler SANZU-SAMPLER
 mode random 1 out-of <rate>
flow exporter SANZU
 destination <collector>
 source Loopback0
 transport udp 2055
 export-protocol netflow-v9
 template data timeout 60
 option sampler-table timeout 60
 option interface-table timeout 60
flow monitor SANZU-V4
 exporter SANZU
 record netflow ipv4 original-input
 cache timeout active 60
 cache timeout inactive 15
interface <if>
 ip flow monitor SANZU-V4 sampler SANZU-SAMPLER input
```

`option sampler-table` is what lets goflow2 learn the rate. Use `input` only (no `ip flow monitor ... output`, no `ip flow egress`). Set `snmp ifindex persist` so ifIndexes in `interfaces.csv` stay valid across reloads.

### Cisco IOS XR (v9)

```
flow exporter-map SANZU
 version v9
  options sampler-table timeout 60
  options interface-table timeout 60
  template data timeout 60
 transport udp 2055
 source Loopback0
 destination <collector>
flow monitor-map SANZU-V4
 record ipv4
 exporter SANZU
 cache timeout active 60
 cache timeout inactive 15
sampler-map SANZU-SAMPLER
 random 1 out-of <rate>
interface <if>
 flow ipv4 monitor SANZU-V4 sampler SANZU-SAMPLER ingress
```

### Arista EOS (sFlow)

```
sflow sample <rate>
sflow destination <collector> 6343
sflow source-interface Loopback0
sflow run
```

sFlow samples packets, so there are no flow timeouts or templates. Bytes are L2 frame lengths, so totals are a few percent above NetFlow figures for the same traffic. goflow2 drops sFlow counter samples. goflow2 v2.2.7 records the sFlow **agent address** from the datagram as the exporter address, not the UDP source (seen in the Docker demo, `deploy/docker/demo.yaml`), so `exporters.csv` needs the agent address; setting the agent and the source interface to the same loopback keeps both in step. A pilot must still check how output ifIndex special values (0, "multiple", "discard") show up.

### MikroTik RouterOS (Traffic Flow, v9 or IPFIX)

```
/ip traffic-flow set enabled=yes interfaces=all active-flow-timeout=1m inactive-flow-timeout=15s
/ip traffic-flow target add dst-address=<collector> port=2055 version=9 v9-template-refresh=20 v9-template-timeout=1m src-address=<loopback>
```

Check that your RouterOS release has `src-address` on the target. Traffic Flow is normally unsampled: set `sampling_rate` to `1` in `exporters.csv`.

### Linux (softflowd or pmacct)

Use NetFlow v9 or IPFIX to `<collector>:2055`, an active timeout (softflowd `maxlife`, pmacct `nfprobe_timeouts`) of 60 s or less, and a fixed source address. These probes see every packet on the capture interface, so they are unsampled (`sampling_rate` `1`) unless you configure sampling. Capture on one side of the host only, or each packet is recorded twice.

## 3. Inventory side

The inventory lives in `connect/data/` ([docs/enrichment.md](enrichment.md) has the full workflow).

1. Add the exporter to `connect/data/exporters.csv`: `address,name,site,role,sampling_rate`. `address` is the export source address from step 1. `sampling_rate` is the rate configured on the router (`1` if unsampled). Leave it empty only if you rely on the router to report the rate.
2. Add every monitored interface to `connect/data/interfaces.csv`: `exporter_address,if_index,name,description,speed,boundary`. Set `boundary` to `external` on every port that faces another network: transit, peering, IX, and customer ports if customers count as outside your network. Set `internal` on links between your own routers and on your own LANs and servers. The default dashboard filter ("Count: Entering at the edge") counts each packet once, at the `external` interface where it entered; traffic that starts on an `internal` port shows under "Leaving at the edge" instead. An interface left blank is not counted under either, and its share shows in the overview stat "Traffic not counted: unknown boundary". The full rules are in "Counting each packet once" in [grafana/dashboards/README.md](../grafana/dashboards/README.md). Take ifIndexes from SNMP (`IF-MIB::ifName`).
3. Run `make enrich-data`, then `make test` (needs Docker, `python3` and Go; it fails if `gen/` is out of date or an input is invalid).
4. Commit the CSV files and `connect/data/gen/`.
5. Roll Connect. Docker: `docker compose ... restart connect` (enough for changed files; a changed environment variable such as `GEOIP_DB_EPOCH` needs a recreate, `make up`). Kubernetes with `connect.sampleData`: `helm upgrade` with the new chart files; the pod template checksum changes, so Connect rolls. Kubernetes with your own `connect.dataVolume`: update the volume's contents, then `kubectl rollout restart deployment/<release>-connect`; the chart cannot see the volume, so `helm upgrade` alone does not roll Connect. The Kubernetes ConfigMap holds at most 900 KiB of Connect files (about 8-9k interfaces); beyond that, see `connect.dataVolume` in [deploy/helm/README.md](../deploy/helm/README.md).

Enrichment happens at ingest and is stored in the raw rows and the rollups (one year for `flows_1h`). **Load the inventory before you turn on export.** Flows that arrive before the inventory is loaded keep empty names and boundaries (and, with no rate from the router, `sampling_rate` 0) for as long as they are kept. They cannot be re-enriched: [rebuilding or backfilling a rollup](rollups.md#rebuild-a-rollup-from-raw) copies the stored, still empty, values, and inserting raw rows into a rollup that already has them counts them twice. Note the time you loaded the inventory, and do not report on the exporter before it.

## 4. Confirm the exporter is healthy

Wait 5 minutes after turning on export, then check each item. The exporter counts in reports only when all pass.

| Check | Where | Pass |
|---|---|---|
| Flows arrive under the inventory name | Exporters dashboard, table "Exporters" | The exporter shows by name, not by address. If it shows as a bare address, the source address does not match `exporters.csv`. |
| Sampling rate known | Same table, columns "sampling rates" and "unknown sampling share" | Rates are the configured rate; unknown share is 0. Alert `SanzuExporterUnknownSamplingRate` is not firing. |
| Interfaces known | Exporters dashboard, table "Interfaces" | Every interface carrying traffic has a name and a boundary. Pipeline health, "Enrichment miss ratio per processor": `interface` and `exporter` are about 0. |
| Boundary set | Traffic overview, stat "Traffic not counted: unknown boundary", with Count set to each of "Entering" and "Leaving" | Does not rise when the exporter is added. |
| No silence | Alert `SanzuExporterSilent` | Not firing for this exporter. |
| Numbers match SNMP | Exporters dashboard, "Inbound traffic per interface", 5-minute averages | Within 5-10% of the SNMP ifHCInOctets rate for the same interface. |
| Survives a collector restart | Kubernetes: delete one goflow2 pod | Flows resume within 60 s, with no rise in the unknown sampling share. |

The two alerts read the `sanzu_exporter_*` series of the Prometheus job `clickhouse-exporters`. Docker scrapes it out of the box. On Kubernetes the chart adds it to PodMonitor `<release>-clickhouse` (one ClickHouse pod, shard 0 replica 0) only when `monitoring.serviceMonitors.enabled` is true. Without that, or without a Prometheus that picks up the PodMonitor, both alerts load but never fire, so a "not firing" there proves nothing. Check that the series exist (`sanzu_exporter_last_flow_age_seconds{exporter="<address>"}` in Prometheus) before you trust the alert rows; if they do not, use the dashboard rows and the query below instead.

In ClickHouse, per exporter over the last hour:

```sql
SELECT exporter_name, arrayJoin(if(empty(enrich_missing), ['ok'], enrich_missing)) AS flag,
       count() AS flows, countIf(sampling_rate = 0) AS rate_0
FROM sanzu.flows WHERE time_received > now() - 3600
GROUP BY exporter_name, flag ORDER BY exporter_name, flag
```

Every exporter should show only `ok`. `exporter` means the source address is not in the inventory, `interface` means an ifIndex is missing from `interfaces.csv`, and `sampling` means neither the flow nor the inventory gave a sampling rate.
