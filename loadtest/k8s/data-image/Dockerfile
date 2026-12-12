# The bench fleet's enrichment data (loadtest/data/gen, built by loadtest/gen_data.py) as an
# image Kubernetes mounts as an image volume at /connect/data of the Connect pods
# (values-bench.yaml). A ConfigMap cannot carry it: interfaces.blobl alone is 1.27 MB and a
# ConfigMap holds 1 MiB. Build: loadtest/k8s/build-data-image.sh.
FROM scratch
COPY gen /gen
