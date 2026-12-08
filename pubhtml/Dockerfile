# Sanzu documentation site: static files served by nginx on port 80.
# Build context is this folder (pubhtml/). See README.md for Dokploy settings.
FROM nginx:1.30.8-alpine@sha256:8eb04fe3b385090e9aa02961f77398ad09b6bf33ab07f6669a5bb7acce22c0d3

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --chown=root:root . /usr/share/nginx/html/
RUN cd /usr/share/nginx/html \
 && rm -rf 50x.html Dockerfile nginx.conf README.md PRODUCT.md DESIGN.md tools .impeccable .dockerignore \
 && find . -type d -exec chmod 755 {} + \
 && find . -type f -exec chmod 644 {} + \
 && nginx -t

EXPOSE 80
HEALTHCHECK --interval=30s --timeout=3s --retries=3 CMD wget -q -O /dev/null http://127.0.0.1/healthz || exit 1
