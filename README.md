# trace-llm-proxy

Transparent LLM trace proxy for the existing New API deployment.

Default path:

```text
client -> nginx -> trace-llm-proxy -> new-api -> upstream model
                      |
                      +-> local NDJSON trace file
                      +-> Langfuse, when configured
```

The proxy does not replace New API. New API still handles users, tokens, quota, routing, billing, and upstream channels.

## What It Records

- Request metadata: path, method, client IP, user agent, status, latency.
- Hashed `Authorization` token, never the raw token.
- Request body and response body, capped by `TRACE_MAX_CAPTURE_BYTES`.
- OpenAI-compatible model, `stream`, and `usage` fields when present.
- SSE streaming responses are forwarded as chunks and summarized into text for trace output.
- A durable local file copy under `traces/trace-YYYYMMDD.ndjson`.
- Optional Langfuse trace and generation via `/api/public/ingestion`.

By default, only LLM-like API paths are recorded, such as `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/v1/embeddings`, image, and audio endpoints. Set `TRACE_RECORD_ALL_PATHS=true` only if you intentionally want non-LLM New API traffic in the trace files.

## Run Locally Against Current New API

```bash
cd /home/ubuntu/allinone/trace-llm-proxy
cp .env.example .env
docker compose up -d --build
curl --noproxy '*' -sS http://127.0.0.1:45003/_trace_proxy/health
```

If your user cannot access Docker directly, use `sudo docker compose ...` instead.

The standalone compose joins the existing Docker network `new-api_new-api-network` and forwards to `http://new-api:3000`.

## Enable Langfuse

Edit `.env`:

```env
LANGFUSE_ENABLED=true
LANGFUSE_HOST=http://langfuse-langfuse-web-1:3000
LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...
TRACE_AUTH_HASH_SALT=use-a-long-random-string
```

This host is the Docker-internal Langfuse address. Langfuse does not need to be exposed publicly.

## Test Before Switching Nginx

Send a request directly to the proxy port:

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer YOUR_NEW_API_TOKEN' \
  -d '{
    "model": "YOUR_MODEL",
    "messages": [{"role": "user", "content": "hello"}],
    "stream": false
  }'
```

Then inspect the local trace:

```bash
sudo tail -n 1 /home/ubuntu/allinone/trace-llm-proxy/traces/trace-$(date -u +%Y%m%d).ndjson
```

## Switch Nginx After Validation

Your current Nginx upstream points to New API on `127.0.0.1:45000`. After validating the proxy, change it to the proxy port:

```nginx
upstream new_api_gateway {
    server 127.0.0.1:45003;
    keepalive 32;
}
```

Then run `nginx -t` and reload Nginx.

Do this only after direct proxy testing works, because this puts all domain traffic through the trace proxy.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `UPSTREAM_BASE_URL` | `http://new-api:3000` | New API upstream base URL. |
| `TRACE_PROXY_PORT` | `45003` | Host port exposed by Docker Compose. |
| `TRACE_PROXY_CONTAINER_USER` | `0:0` | Container user for writing bind-mounted trace files. |
| `TRACE_FILE_ENABLED` | `true` | Write local NDJSON trace files. |
| `TRACE_LOG_DIR` | `/app/traces` | Container trace directory. |
| `TRACE_MAX_CAPTURE_BYTES` | `1048576` | Max captured request/response bytes per side. Forwarding still continues after truncation. |
| `TRACE_QUEUE_SIZE` | `256` | Max queued completed trace records. When full, traces are dropped instead of delaying proxied requests. |
| `TRACE_WORKERS` | `4` | Background workers that write local traces and send Langfuse ingestion requests. |
| `TRACE_CAPTURE_HEADERS` | `false` | Capture sanitized headers. Sensitive header-like names are redacted. |
| `TRACE_RECORD_ALL_PATHS` | `false` | Record all HTTP paths instead of only LLM-like endpoints. |
| `TRACE_AUTH_HASH_SALT` | empty | Salt for hashing `Authorization`. Set this before production use. |
| `LANGFUSE_ENABLED` | auto/false in compose | Send LLM calls to Langfuse when enabled. |
| `LANGFUSE_HOST` | empty | Langfuse base URL. |
| `LANGFUSE_PUBLIC_KEY` | empty | Langfuse project public key. |
| `LANGFUSE_SECRET_KEY` | empty | Langfuse project secret key. |
| `LANGFUSE_ENVIRONMENT` | `production` | Environment tag sent to Langfuse. |

## Privacy Notes

This records prompt and completion content. Use it only where you are allowed to retain that data. At minimum, keep the service bound to localhost, protect the trace files, set retention cleanup, and avoid enabling `TRACE_CAPTURE_HEADERS` unless you need it.

## Handoff

Operational handoff is in [HANDOFF.md](./HANDOFF.md). It covers cutover, rollback, validation, retention, and common failure modes.
