ARG DEPS=downloaded
FROM --platform=$BUILDPLATFORM golang:1.26.12-alpine AS base
WORKDIR /src
COPY go.mod go.sum ./

FROM base AS downloaded
RUN go mod download

FROM base AS vendored
COPY --from=gomodvendor / /src/vendor/
ENV GOPROXY=off GOFLAGS=-mod=vendor

FROM ${DEPS} AS build
COPY . .
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -tags timetzdata -trimpath \
    -ldflags="-s -w -X go-sre-harness/internal/app.Version=$VERSION" -o /out/harness ./cmd/harness
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -tags timetzdata -trimpath -ldflags="-s -w" -o /out/harness-observer ./cmd/harness-observer

RUN mkdir -p /out/tmp && chmod 1777 /out/tmp

FROM scratch
ARG VERSION=dev
LABEL org.opencontainers.image.version=$VERSION \
      org.opencontainers.image.source="https://github.com/rainyZhou2/SreAgentHarness" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ /
COPY LICENSE /LICENSE
USER 65532:65532
ENV HARNESS_HTTP_ADDR=0.0.0.0:8080 HARNESS_ARTIFACT_DIR=/data/artifacts
EXPOSE 8080 9090
ENTRYPOINT ["/harness"]
CMD ["all"]
