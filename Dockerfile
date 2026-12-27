FROM --platform=$BUILDPLATFORM golang:1.26.12-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath \
    -ldflags="-s -w -X go-sre-harness/internal/app.Version=$VERSION" -o /out/harness ./cmd/harness
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -ldflags="-s -w" -o /out/harness-observer ./cmd/harness-observer

FROM gcr.io/distroless/static-debian12:nonroot
ARG VERSION=dev
LABEL org.opencontainers.image.version=$VERSION \
      org.opencontainers.image.source="https://github.com/rainyZhou2/SreAgentHarness" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/harness /harness
COPY --from=build /out/harness-observer /harness-observer
COPY LICENSE /LICENSE
USER 65532:65532
ENV HARNESS_HTTP_ADDR=0.0.0.0:8080 HARNESS_ARTIFACT_DIR=/data/artifacts
EXPOSE 8080 9090
ENTRYPOINT ["/harness"]
CMD ["all"]
