#!/usr/bin/env python3
"""Turn the Docker loader config (loadtest/data/loader.yaml, written by loadtest/gen_data.py)
into the k3s one: same input, same pipeline, same record pool; only the `output:` section is
replaced so the producer speaks to Strimzi's TLS + SCRAM listener (the Docker one is plaintext
kafka:9092). Brokers, user and password come from the pod's environment.

  mkloader.py SRC DST
"""
import re
import sys

OUTPUT = '''output:
  kafka_franz:
    seed_brokers: [ "${KAFKA_BROKERS}" ]
    tls:
      enabled: true          # roots: Go's system pool, SSL_CERT_DIR holds the Strimzi cluster CA
    sasl:
      - mechanism: SCRAM-SHA-512
        username: "${KAFKA_SASL_USER}"
        password: "${KAFKA_SASL_PASSWORD}"
    topic: ${KAFKA_TOPIC}
    key: '${! @key }'
    partitioner: murmur2_hash
    max_in_flight: 32
    compression: none
    idempotent_write: false  # no IdempotentWrite ACL on the goflow2 user; at-least-once is fine here
'''


def main(src, dst):
    text = open(src).read()
    new, n = re.subn(r"(?ms)^output:\n.*?(?=^metrics:)", lambda m: OUTPUT, text)
    if n != 1:
        sys.exit("mkloader: expected exactly one output: section before metrics: in " + src)
    if "kafka:9092" in new:
        sys.exit("mkloader: plaintext broker left in the config")
    with open(dst, "w") as f:
        f.write(new)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
