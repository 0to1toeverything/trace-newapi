# trace-llm-proxy Handoff

## Purpose

`trace-llm-proxy` is a transparent reverse proxy placed in front of New API to capture LLM request and response traces.

It is intentionally narrow:

- New API remains the source of truth for users, API tokens, quota, billing, model routing, and upstream provider keys.
- The proxy forwards traffic to New API and records a copy of request/response metadata.
- Local NDJSON trace files are written even when Langfuse is disabled or unavailable.
- Langfuse ingestion is optional and controlled by environment variables.
- By default, only LLM-like API paths are recorded. Non-LLM New API traffic is not stored unless `TRACE_RECORD_ALL_PATHS=true`.

## Runtime Path

Before cutover:

```text
client -> nginx -> new-api:45000 -> New API container
```

After cutover:

```text
client -> nginx -> trace-llm-proxy:45003 -> New API container
                                  |
                                  +-> ./traces/trace-YYYYMMDD.ndjson
                                  +-> Langfuse, if enabled
```

## Repository Layout

```text
/home/ubuntu/allinone/trace-llm-proxy
├── main.go              # proxy, capture, local trace sink, Langfuse sink
├── main_test.go         # forwarding and streaming capture tests
├── go.mod               # standard-library-only Go module
├── Dockerfile           # static binary build, minimal runtime image
├── docker-compose.yml   # standalone service joining New API's Docker network
├── .env.example         # production config template
├── README.md            # user-facing setup guide
├── HANDOFF.md           # this operations handoff
└── Makefile             # convenience commands using Docker
```

## Important Ports and Networks

- Current New API host port: `127.0.0.1:45000`
- Trace proxy host port: `127.0.0.1:45003`
- Trace proxy container port: `8080`
- Existing Docker network joined by proxy: `new-api_new-api-network`
- New API upstream inside Docker network: `http://new-api:3000`

The proxy is intentionally bound to localhost on the host. Public access should continue through Nginx only.

## First-Time Setup

```bash
cd /home/ubuntu/allinone/trace-llm-proxy
cp .env.example .env
```

Edit `.env`:

```env
TRACE_AUTH_HASH_SALT=replace-with-a-long-random-string
LANGFUSE_ENABLED=false
```

If Langfuse is ready:

```env
LANGFUSE_ENABLED=true
LANGFUSE_HOST=http://langfuse-langfuse-web-1:3000
LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...
LANGFUSE_ENVIRONMENT=production
```

This is the Docker-internal Langfuse web address. Langfuse can stay local-only.

## Build and Start

```bash
cd /home/ubuntu/allinone/trace-llm-proxy
docker compose up -d --build
```

If the current user cannot access `/var/run/docker.sock`, use:

```bash
sudo docker compose up -d --build
```

Check health:

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/_trace_proxy/health
```

Expected shape:

```json
{"ok":true,"upstream":"http://new-api:3000","langfuse":false,"file":true}
```

## Validate Before Nginx Cutover

Send one real New API request directly to the proxy:

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer YOUR_NEW_API_TOKEN' \
  -d '{
    "model": "YOUR_MODEL",
    "messages": [{"role": "user", "content": "hello from trace proxy"}],
    "stream": false
  }'
```

Confirm a trace was written:

```bash
sudo tail -n 1 /home/ubuntu/allinone/trace-llm-proxy/traces/trace-$(date -u +%Y%m%d).ndjson
```

Check these fields:

- `status` is `200`
- `model` is the model you requested
- `request_body` contains the prompt
- `response_body` contains the model response
- `auth_hash` is present but the raw token is not present
- `usage` appears when the upstream response includes usage

If Langfuse is enabled, confirm the same request appears in the Langfuse project.

## Nginx Cutover

Current New API Nginx config is expected at:

```text
/etc/nginx/sites-available/new-api
```

Change:

```nginx
upstream new_api_gateway {
    server 127.0.0.1:45000;
    keepalive 32;
}
```

To:

```nginx
upstream new_api_gateway {
    server 127.0.0.1:45003;
    keepalive 32;
}
```

Then:

```bash
sudo nginx -t
sudo systemctl reload nginx
```

Post-cutover checks:

```bash
curl --noproxy '*' -sS https://neverinicu.icu/api/status
docker compose logs --tail 100 trace-llm-proxy
sudo tail -n 3 /home/ubuntu/allinone/trace-llm-proxy/traces/trace-$(date -u +%Y%m%d).ndjson
```

## Rollback

Rollback is only the Nginx upstream change:

```nginx
upstream new_api_gateway {
    server 127.0.0.1:45000;
    keepalive 32;
}
```

Then:

```bash
sudo nginx -t
sudo systemctl reload nginx
```

New API data, users, tokens, channels, and billing are not modified by this proxy.

## Operational Commands

From `/home/ubuntu/allinone/trace-llm-proxy`:

```bash
docker compose ps
docker compose logs -f trace-llm-proxy
docker compose restart trace-llm-proxy
docker compose down
docker compose up -d --build
```

Use `sudo docker compose ...` if Docker requires elevated permissions on this host.

Health:

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/_trace_proxy/health
```

Trace files:

```bash
ls -lh traces/
sudo tail -n 1 traces/trace-$(date -u +%Y%m%d).ndjson
```

## Configuration Reference

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `TRACE_PROXY_BIND_HOST` | no | `127.0.0.1` | Host bind address in Compose. Keep localhost. |
| `TRACE_PROXY_PORT` | no | `45003` | Host port used by Nginx after cutover. |
| `TRACE_PROXY_CONTAINER_USER` | no | `0:0` | Container user used so bind-mounted trace files are writable in user-namespaced Docker. |
| `UPSTREAM_BASE_URL` | yes | `http://new-api:3000` | New API container URL. |
| `TRACE_FILE_ENABLED` | no | `true` | Keep true for durable local audit copy. |
| `TRACE_LOG_DIR` | no | `/app/traces` | Container path. Mounted to `./traces`. |
| `TRACE_MAX_CAPTURE_BYTES` | no | `1048576` | Capture cap per request side and response side. |
| `TRACE_QUEUE_SIZE` | no | `256` | Max queued completed trace records. Full queues drop trace records instead of delaying proxied requests. |
| `TRACE_WORKERS` | no | `4` | Background workers for local trace writes and Langfuse ingestion. |
| `TRACE_CAPTURE_HEADERS` | no | `false` | If true, captures sanitized headers. |
| `TRACE_RECORD_ALL_PATHS` | no | `false` | If true, records non-LLM New API paths too. Keep false for normal use. |
| `TRACE_AUTH_HASH_SALT` | production yes | empty | Used to hash Authorization token values. |
| `LANGFUSE_ENABLED` | no | `false` in Compose | Enables Langfuse ingestion. |
| `LANGFUSE_HOST` | if Langfuse enabled | empty | Example: `https://cloud.langfuse.com`. |
| `LANGFUSE_PUBLIC_KEY` | if Langfuse enabled | empty | Project public key. |
| `LANGFUSE_SECRET_KEY` | if Langfuse enabled | empty | Project secret key. |
| `LANGFUSE_ENVIRONMENT` | no | `production` | Sent to Langfuse. |

## Data Retention

Trace files contain prompts and completions. Add retention according to your policy.

Simple 30-day cleanup:

```bash
find /home/ubuntu/allinone/trace-llm-proxy/traces -type f -name 'trace-*.ndjson' -mtime +30 -delete
```

Suggested cron:

```cron
15 3 * * * find /home/ubuntu/allinone/trace-llm-proxy/traces -type f -name 'trace-*.ndjson' -mtime +30 -delete
```

## Troubleshooting

Health fails:

- Check `docker compose ps`.
- Check `docker compose logs --tail 100 trace-llm-proxy`.
- Confirm port `45003` is not already used.

Proxy returns `502`:

- Confirm New API is running.
- Confirm Docker network `new-api_new-api-network` exists.
- Confirm `UPSTREAM_BASE_URL=http://new-api:3000`.

No local trace file:

- Confirm `TRACE_FILE_ENABLED=true`.
- Confirm `./traces` exists and is writable by Docker.
- Confirm the request path is an LLM endpoint, or set `TRACE_RECORD_ALL_PATHS=true` for broad HTTP tracing.
- If logs show `permission denied`, keep `TRACE_PROXY_CONTAINER_USER=0:0` or fix host directory ownership for the container UID.
- Make sure you have completed the response body; traces are finalized when the proxied response closes.

No Langfuse trace:

- Local file should still exist; inspect it first.
- Check `LANGFUSE_ENABLED=true`.
- Check `LANGFUSE_HOST`, `LANGFUSE_PUBLIC_KEY`, and `LANGFUSE_SECRET_KEY`.
- Check container logs for `langfuse sink error`.
- Langfuse failures do not block traffic; they are logged and local traces continue.

Streaming looks incomplete in trace:

- The client must read the stream to completion for the final trace record to include all chunks.
- `TRACE_MAX_CAPTURE_BYTES` can truncate very long streams; increase if needed.

Raw token leaked:

- `Authorization`, cookies, key/token/secret-like headers are redacted when header capture is enabled.
- The raw token is not stored separately; only `auth_hash` is stored.
- If prompts contain secrets, this proxy will record them unless you add content redaction logic.

## Security Notes

- This proxy records sensitive model inputs and outputs.
- Keep host binding on `127.0.0.1`.
- Restrict access to `traces/`.
- Set `TRACE_AUTH_HASH_SALT` before production use.
- Do not commit `.env`.
- Prefer short retention until compliance requirements are clear.

## Maintenance Notes

- The service uses only the Go standard library.
- No database is required.
- Local trace writing is append-only NDJSON by UTC date.
- The proxy does not retry upstream requests; retry behavior remains with New API or clients.
- Langfuse ingestion errors are non-fatal and do not affect user traffic.
