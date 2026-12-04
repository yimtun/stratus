# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY pkg ./pkg
ARG TAG=dev
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build \
    -ldflags "-X github.com/stratus/csi-driver/pkg/driver.Version=${TAG}" \
    -o /out/stratus ./cmd/stratus

# The node plugin needs mount/mkfs tooling; use a small base that has them.
FROM alpine:3.20
RUN apk add --no-cache e2fsprogs xfsprogs util-linux blkid
COPY --from=build /out/stratus /usr/local/bin/stratus
ENTRYPOINT ["/usr/local/bin/stratus"]
