#!/bin/sh
# Pinned Kubernetes tooling for the helm tests. Source it: `. tests/helm/tools.sh; need helm kubeconform`.
# Binaries live in $SANZU_TOOLS_DIR (default ~/.cache/sanzu/tools); a missing or wrong binary is
# downloaded and sha256-checked. No sudo, nothing installed system-wide. Linux amd64 only.
SANZU_TOOLS_DIR="${SANZU_TOOLS_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/sanzu/tools}"

HELM_VERSION=v4.3.2
HELM_TGZ_SHA=d1c0278d46beab79582d7e50f5b3dc206944ba8e577cde618513fd07daa53983
HELM_BIN_SHA=876242ea89b1fc07692e179d9abdc47028979fb64b20d85448e85193c8b04931
KUBECTL_VERSION=v1.37.3
KUBECTL_BIN_SHA=9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c
KIND_VERSION=v0.33.0
KIND_BIN_SHA=aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d
KUBECONFORM_VERSION=v0.8.0
KUBECONFORM_TGZ_SHA=9bc2bffbf71f261128533edaf912153948b7ff238f9a531ae6d34466ec287883
KUBECONFORM_BIN_SHA=457722b36e98d7bdbc91525e594951ef5d7ea3a29da2d13b9b28a2fb8a5097b7

_tools_die() { echo "tools: $*" >&2; exit 1; }
_tools_sha() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }

# _tools_fetch NAME URL TGZ_SHA_OR_EMPTY BIN_SHA [MEMBER]
_tools_fetch() {
    _n="$1"; _u="$2"; _ts="$3"; _bs="$4"; _m="${5:-}"
    [ "$(_tools_sha "$SANZU_TOOLS_DIR/$_n")" = "$_bs" ] && return 0
    case "$(uname -sm)" in "Linux x86_64") ;; *) _tools_die "only linux amd64 is supported; put $_n in SANZU_TOOLS_DIR" ;; esac
    mkdir -p "$SANZU_TOOLS_DIR" || _tools_die "cannot create $SANZU_TOOLS_DIR"
    _d=$(mktemp -d) || _tools_die "mktemp"
    if ! curl -fsSL -o "$_d/dl" "$_u"; then rm -rf "$_d"; _tools_die "download failed: $_u"; fi
    if [ -n "$_ts" ]; then
        [ "$(_tools_sha "$_d/dl")" = "$_ts" ] || { rm -rf "$_d"; _tools_die "checksum mismatch: $_u"; }
        tar -xzf "$_d/dl" -C "$_d" "$_m" || { rm -rf "$_d"; _tools_die "extract $_m"; }
        mv "$_d/$_m" "$_d/bin"
    else
        mv "$_d/dl" "$_d/bin"
    fi
    [ "$(_tools_sha "$_d/bin")" = "$_bs" ] || { rm -rf "$_d"; _tools_die "binary checksum mismatch: $_n"; }
    chmod 755 "$_d/bin" && mv "$_d/bin" "$SANZU_TOOLS_DIR/$_n"
    rm -rf "$_d"
}

# need TOOL... : make sure each pinned tool is in SANZU_TOOLS_DIR and on PATH.
need() {
    for _t in "$@"; do
        case "$_t" in
            helm) _tools_fetch helm "https://get.helm.sh/helm-$HELM_VERSION-linux-amd64.tar.gz" "$HELM_TGZ_SHA" "$HELM_BIN_SHA" linux-amd64/helm ;;
            kubectl) _tools_fetch kubectl "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl" "" "$KUBECTL_BIN_SHA" ;;
            kind) _tools_fetch kind "https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-linux-amd64" "" "$KIND_BIN_SHA" ;;
            kubeconform) _tools_fetch kubeconform "https://github.com/yannh/kubeconform/releases/download/$KUBECONFORM_VERSION/kubeconform-linux-amd64.tar.gz" "$KUBECONFORM_TGZ_SHA" "$KUBECONFORM_BIN_SHA" kubeconform ;;
            *) _tools_die "unknown tool $_t" ;;
        esac
    done
    case ":$PATH:" in *":$SANZU_TOOLS_DIR:"*) ;; *) PATH="$SANZU_TOOLS_DIR:$PATH"; export PATH ;; esac
}
