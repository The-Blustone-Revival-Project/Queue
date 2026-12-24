FROM golang:1.27.4-bookworm AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /queue ./cmd/queue && mkdir /data && chown 65532 /data
FROM scratch
COPY --from=builder /queue /queue
COPY --from=builder --chown=65532:65532 /data /data
COPY LICENSE /LICENSE
USER 65532:65532
ENTRYPOINT ["/queue"]
