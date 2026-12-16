FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -o /out/distkv ./cmd/distkv

FROM alpine:3.20

RUN apk add --no-cache ca-certificates && mkdir -p /data
COPY --from=builder /out/distkv /usr/local/bin/distkv

VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/distkv"]
