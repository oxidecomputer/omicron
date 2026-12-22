#!/usr/bin/env bash
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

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
