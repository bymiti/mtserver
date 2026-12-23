# Build on the native platform and cross-compile for the target one.
FROM --platform=$BUILDPLATFORM golang:1 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# The version the server reports. Without one it reports "devel".
ARG VERSION=
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/mtserver ./cmd/mtserver
RUN mkdir -p /out/run/mtserver

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/mtserver /mtserver
# A directory for the Unix sockets that the default user can write to. A new
# named volume mounted here takes over its owner.
COPY --from=build --chown=65532:65532 /out/run/mtserver /run/mtserver
EXPOSE 7300 7301 7302/udp
USER nonroot:nonroot
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["/mtserver", "health"]
ENTRYPOINT ["/mtserver"]
