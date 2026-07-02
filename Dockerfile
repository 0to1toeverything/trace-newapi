FROM golang:1.22-alpine AS build

WORKDIR /src
COPY go.mod ./
COPY *.go ./

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/trace-llm-proxy .

FROM alpine:3.20

RUN adduser -D -H appuser \
    && mkdir -p /app/traces \
    && chown -R appuser:appuser /app

WORKDIR /app
COPY --from=build /out/trace-llm-proxy /usr/local/bin/trace-llm-proxy

USER appuser
EXPOSE 8080

ENTRYPOINT ["trace-llm-proxy"]
