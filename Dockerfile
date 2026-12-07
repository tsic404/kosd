# The control-plane artifact and the schedule job's worker entry. The
# published tag must be the reference pkg/install renders (install.DefaultImage),
# so what an installation pulls is exactly what this file builds; the same
# digest may be passed as --backup-image.
FROM golang:1.27-alpine AS build

WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/kos-control-plane ./cmd/kos-control-plane \
    && go build -trimpath -ldflags="-s -w" -o /out/kos-backup ./cmd/kos-backup

FROM alpine:3.22

# The process keeps its database beside itself; the directory exists in the
# image so a deployment may mount a volume over it or run without one. The
# package directory is where a deployment mounts the package volume (C-17).
RUN adduser -D -u 65532 -h /var/lib/kosd kos \
    && mkdir -p /var/lib/kosd/packages \
    && chown -R 65532:65532 /var/lib/kosd
COPY --from=build /out/kos-control-plane /usr/local/bin/kos-control-plane
# The worker entry a policy's CronJob runs (KOSD-C-41). It only acknowledges
# the scheduled instant; the copy stays on the control plane, so the entry
# needs no volume mounts and no API access.
COPY --from=build /out/kos-backup /usr/local/bin/kos-backup

USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/kos-control-plane"]
