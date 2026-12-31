#!/usr/bin/env bash
# Local convenience build script for douyin-engine.
# Builds a pure-Go (CGO_ENABLED=0) binary and installs atomically to
# `${MORNING_HOME:-$HOME/.morning}/bin/douyin-engine`.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env.local"
if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

TARGET_BIN="${1:-${MORNING_HOME:-$HOME/.morning}/bin/douyin-engine}"
if [[ -n "${DOUYIN_VERSION:-}" ]]; then
  VERSION="$DOUYIN_VERSION"
else
  EXACT_TAG="$(git -C "$REPO_ROOT" describe --tags --exact-match 2>/dev/null || true)"
  if [[ "$EXACT_TAG" =~ ^(engine/)?v([0-9]+\.[0-9]+\.[0-9]+.*)$ ]]; then
    VERSION="${BASH_REMATCH[2]}"
  else
    VERSION="0.0.0-dev"
  fi
fi

COMMIT="$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo 'unknown')"
BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

PKG="github.com/vibeidle/morning-plugin-douyin/internal/version"
LDFLAGS="-s -w -X ${PKG}.Version=${VERSION} -X ${PKG}.Commit=${COMMIT} -X ${PKG}.BuildTime=${BUILD_TIME}"

mkdir -p "$(dirname "$TARGET_BIN")"
TMP_BIN="${TARGET_BIN}.new.$$"
trap 'rm -f "$TMP_BIN"' EXIT

(cd "$REPO_ROOT" && CGO_ENABLED=0 go build -trimpath -ldflags "$LDFLAGS" -o "$TMP_BIN" ./cmd/douyin-engine)

chmod 0755 "$TMP_BIN"
mv "$TMP_BIN" "$TARGET_BIN"
echo "Built $TARGET_BIN (version=$VERSION, commit=$COMMIT)"
