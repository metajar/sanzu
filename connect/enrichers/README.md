# connect/enrichers

One `<name>.yaml` per Sanzu enricher: whether it runs, its source settings and any
cache overrides. `sanzu_enrichers` (connect/processors/enrich_plugins.yaml) reads
every `*.yaml` here when Connect starts; restart Connect after a change.

- `make enrichers-gen` writes the file for a new enricher; it never overwrites one.
- Enable with `SANZU_ENRICH_<NAME>_ENABLED=true`. With none enabled the processor
  does nothing: no columns, no flags.
- `${VAR:default}` is expanded. Secrets are never written here: they come from the
  environment (`SANZU_ENRICH_<NAME>_<FIELD>`).
- A malformed file, an unknown key or an unknown enricher name stops the whole
  processor: every flow is flagged `enrichers:unavailable` (`make test` catches it).
- A source that is down or misconfigured affects only its enricher, which flags
  `<name>:unavailable`.
