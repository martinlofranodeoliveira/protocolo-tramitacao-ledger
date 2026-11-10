# Build dependencies may be downloaded only during image construction; native
# tests and the owned loopback demo run later with --network none.
FROM golang:1.27-bookworm@sha256:d9b6a1beb9474adc2a1ce842573639b44b2a0dd49b6669f51d3821baf9ec37c9 AS build
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2 GOMODCACHE=/opt/go-mod GOCACHE=/tmp/go-cache GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY . .
RUN sh scripts/build-checks.sh

FROM postgres:17-bookworm@sha256:839fbb5a4942a7758dd93e18b42ea5649807491a0545b5eeeb8f0b8bb11857a5 AS pgfilesystem
USER root
RUN groupadd --gid 1000 lab && useradd --uid 1000 --gid 1000 --no-create-home lab

# A genuine PostgreSQL root filesystem, with full distribution notices, without
# inheriting its VOLUME/entrypoint metadata, compiler, checkout or module cache.
# The source module ZIP remains explicitly as a packaged artifact.
FROM scratch
COPY --from=pgfilesystem / /
COPY --from=build /out/app/ /app/
COPY --from=build /out/checks/ /checks/
COPY --from=build /out/qualification/ /opt/qualification/
COPY --from=build /out/qualityguard /opt/protocolo-bin/qualityguard
COPY --from=build /build/THIRD_PARTY/ /opt/protocolo-notices/
COPY --from=build /build/LICENSE /build/THIRD_PARTY_NOTICES.json /opt/protocolo-notices/
ENV PATH=/app:/usr/lib/postgresql/17/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
USER 1000:1000
WORKDIR /tmp
ENTRYPOINT []
CMD ["/app/protocolo-tramitacao-ledger","demo","--assert"]
