# Optional: the sender as an image, for a cluster that cannot pull python:3.13.18-alpine3.24 from Docker Hub.
# Build from the repo root:  docker build -f loadtest/k8s/udp/Dockerfile -t <registry>/sanzu-udpgen:1 .
# Then UDPGEN_IMAGE=<registry>/sanzu-udpgen:1 and the Job's ConfigMap mount at /udp still overrides these copies.
FROM python:3.13.18-alpine3.24
COPY loadtest/k8s/udp/sender.py generator/flowgen.py /udp/
USER 10001
ENV PYTHONDONTWRITEBYTECODE=1
CMD ["python3", "-u", "/udp/sender.py"]
