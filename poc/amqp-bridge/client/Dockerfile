# Comparison client for the AMQP bridge POC.
# Build: docker buildx build --platform linux/amd64 -t <image> poc/amqp-bridge/client
# The Go stage runs on the build host and cross-compiles, so no emulation is needed.
FROM --platform=$BUILDPLATFORM golang:1.24 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/client .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/client /client
USER 65532:65532
ENTRYPOINT ["/client"]
