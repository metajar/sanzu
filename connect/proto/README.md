# Vendored protobuf definitions

`flow.proto` is copied unchanged from goflow2 **v2.2.7** (commit 74af41be),
`pb/flow.proto`: https://raw.githubusercontent.com/netsampler/goflow2/v2.2.7/pb/flow.proto
(sha256 0dd4a64ff52481530ab22854d288598502f7c6683dcbf3ed95f6ab0182d51c85).
Licence: BSD-3-Clause, see `LICENSE.goflow2`.

Update it together with the goflow2 image tag in `deploy/docker/` and `docs/versions.md`.

Wire format note: goflow2 v2 (`-format bin`) writes every Kafka record as one
`flowpb.FlowMessage` prefixed with its varint length (protodelim). The Connect
pipeline strips that prefix before decoding.
