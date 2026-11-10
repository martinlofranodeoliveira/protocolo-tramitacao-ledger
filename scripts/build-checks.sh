#!/bin/sh
set -eu
# Build-time only. Work tree is the Docker-owned /build snapshot, never a host
# service or database. Runtime gates execute only these compiled artifacts.
export CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOWORK=off
mkdir -p /out/app /out/checks /out/qualification
go build -mod=readonly -trimpath -o /tmp/packageprobe ./tools/packageprobe
# Source tree is fully admitted before any artifact/proxy/consumer is produced.
/tmp/packageprobe /build /tmp/protocolo-package
cp /tmp/protocolo-package/source-inventory.json /out/qualification/source-inventory.json
go build -mod=readonly -trimpath -o /out/qualityguard ./tools/qualityguard
go test -mod=readonly -c -o /out/checks/sdk.test ./protocol
go test -mod=readonly -c -o /out/checks/parser.test ./admission
go test -mod=readonly -c -o /out/checks/http.test ./httpservice
go test -mod=readonly -c -o /out/checks/ownedpg.test ./internal/ownedpg
go test -mod=readonly -c -o /out/checks/cli-stdio.test ./cmd/protocolo-tramitacao-ledger
# Install the genuine locally produced SDK ZIP in a NEW module cache; the
# qualified upstream cache supplies unchanged upstream ZIP/mod payloads only.
qualified_proxy="${GOMODCACHE}/cache/download"
export GOPROXY="file:///tmp/protocolo-package/proxy,file://${qualified_proxy}" GOSUMDB=off GOMODCACHE=/tmp/protocolo-fresh-module-cache
cd /tmp/protocolo-package/consumer
go mod download -json github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger@v0.0.0-offlineprobe1 > /out/qualification/installed-module.json
go test -mod=mod -trimpath -c -o /out/checks/installed-consumer.test .
# The shipped executable is ALSO built from the installed module artifact,
# not from the checkout. Internal-package imports remain inside that module.
go build -mod=mod -trimpath -o /out/app/protocolo-tramitacao-ledger github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/cmd/protocolo-tramitacao-ledger
go version -m /out/app/protocolo-tramitacao-ledger > /out/qualification/cli-buildinfo.txt
go list -f '{{.Dir}}' github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/cmd/protocolo-tramitacao-ledger > /out/qualification/cli-installed-origin.txt
go mod verify > /out/qualification/installed-verify.txt
go list -f '{{.Dir}}' github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol > /out/qualification/installed-package-origin.txt
go list -deps -f '{{if .Module}}{{.Module.Path}} {{.Module.Version}}{{end}}' github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol > /out/qualification/compiled-dependencies.txt
cp go.mod /out/qualification/consumer.go.mod
cp go.sum /out/qualification/consumer.go.sum
cp /tmp/protocolo-package/proxy/github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/@v/v0.0.0-offlineprobe1.zip /out/qualification/module.zip

# Baked provenance is immutable/root-owned but must be readable by runtimeUID1000.
chmod 0644 /out/qualification/*
