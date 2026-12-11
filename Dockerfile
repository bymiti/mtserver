# Build on the native platform and cross-compile for the target one.
FROM --platform=$BUILDPLATFORM golang:1 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/mtserver ./cmd/mtserver

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/mtserver /mtserver
EXPOSE 7300 7301 7302/udp
USER nonroot:nonroot
ENTRYPOINT ["/mtserver"]
