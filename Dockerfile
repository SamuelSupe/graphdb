FROM golang:1.27.3-bookworm AS build
ENV GOTOOLCHAIN=local
ARG VERSION=3.3.0
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
WORKDIR /src
COPY go.mod go.sum ./
# Optional trust bundle for builders behind a local TLS proxy. BuildKit
# mounts it only for downloads, keeping the runtime trust store unchanged.
RUN --mount=type=secret,id=ca_bundle,target=/etc/ssl/certs/ca-certificates.crt go mod download
COPY cmd ./cmd
COPY docs/openapi_embed.go docs/openapi.yaml ./docs/
COPY internal ./internal
RUN test "$(go env GOVERSION)" = go1.27.3 && buildinfo_package=github.com/SamuelSupe/graphdb/v3/internal/buildinfo && \
    CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false \
    -ldflags="-s -w -X ${buildinfo_package}.Version=${VERSION} -X ${buildinfo_package}.Commit=${COMMIT} -X ${buildinfo_package}.Date=${BUILD_DATE}" \
    -o /out/graphdb ./cmd/graphdb

FROM alpine:3.20
RUN --mount=type=secret,id=ca_bundle,target=/tmp/ca-bundle.crt \
    if [ -f /tmp/ca-bundle.crt ]; then export SSL_CERT_FILE=/tmp/ca-bundle.crt; fi && \
    apk add --no-cache ca-certificates && adduser -D -H graphdb
RUN mkdir -p /usr/local/share/graphdb /var/lib/graphdb/coord-data && \
    chown -R graphdb:graphdb /var/lib/graphdb
WORKDIR /var/lib/graphdb
ENV GRAPHDB_STORAGE=s3
ENV GRAPHDB_COORD_DATA_DIR=/var/lib/graphdb/coord-data
VOLUME /var/lib/graphdb
USER graphdb
COPY --from=build /out/graphdb /usr/local/bin/graphdb
COPY docs/openapi.yaml /usr/local/share/graphdb/openapi.yaml
EXPOSE 8080 8081
ENTRYPOINT ["graphdb"]
CMD ["serve"]
