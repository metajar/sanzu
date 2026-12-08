#!/bin/sh
# Docs site (pubhtml/) check, no Docker needed: every internal link and anchor resolves, every
# page has a title and description, nothing loads from another host and external links go only
# to github.com, links into this repo name files that exist, generated regions / search index /
# sitemap are up to date, and the release notes have a section for every CHANGELOG.md version.
# Fix a stale result with: python3 pubhtml/tools/site.py sync
set -eu
cd "$(dirname "$0")/.."
exec python3 pubhtml/tools/site.py check
