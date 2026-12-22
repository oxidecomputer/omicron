#!/usr/bin/env bash

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
mkdir -p out/otelcol

go run go.opentelemetry.io/collector/cmd/builder@v0.139.0 \
    --config=tools/otelcol/manifest.yaml --skip-compilation
cd out/otelcol
CGO_ENABLED=0 GOOS="${1:-illumos}" GOARCH="${2:-amd64}" \
    go build -trimpath -tags grpcnotrace -ldflags='-s -w' -o otelcol .
