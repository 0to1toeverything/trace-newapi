# trace-llm-proxy

`trace-llm-proxy` 是部署在 Nginx 与 New API 之间的透明 LLM 请求追踪代理。它不会替代 New API；用户、令牌、额度、计费、渠道和上游模型路由仍由 New API 负责。

代理会转发请求和响应，并异步将 LLM trace 发送到 Langfuse。工程不再把 trace 保存到本地，也不包含本地 Web Viewer。

```text
客户端 -> Nginx -> trace-llm-proxy -> New API -> 上游模型
                         |
                         +-> Langfuse
```

## 记录内容

- 请求方法、路径、查询参数、客户端 IP、User-Agent、状态码和耗时
- 请求体与响应体，单侧最多捕获 `TRACE_MAX_CAPTURE_BYTES` 字节；超过限制只影响 trace，完整流量仍会继续转发
- OpenAI 兼容请求中的 `model`、`stream`，以及响应中的 `usage`
- SSE 流式响应的文本摘要、事件数和 token usage
- 上游 request ID 和部分 rate-limit 响应头
- `Authorization` 的加盐 SHA-256 哈希，不记录原始 Authorization 值
- 可选的脱敏请求头和响应头

默认仅记录常见 LLM 路径，例如 chat completions、responses、messages、embeddings、rerank、图片和音频接口。可通过 `TRACE_RECORD_ALL_PATHS=true` 记录其他路径。

## 前置条件

- 已运行的 New API
- 已运行或可访问的 Langfuse，以及项目的 Public Key 和 Secret Key
- Docker 与 Docker Compose
- 默认配置要求存在 Docker 网络 `new-api_new-api-network`，并且 New API 容器在该网络中可通过 `http://new-api:3000` 访问

## 配置

复制配置模板：

```bash
cp .env.example .env
```

至少填写：

```env
TRACE_AUTH_HASH_SALT=替换为足够长的随机字符串
LANGFUSE_ENABLED=true
LANGFUSE_HOST=http://langfuse-langfuse-web-1:3000
LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...
```

配置项如下：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `TRACE_PROXY_BIND_HOST` | `127.0.0.1` | Compose 发布端口的监听地址，建议保持仅本机可访问 |
| `TRACE_PROXY_PORT` | `45003` | Compose 发布到宿主机的端口 |
| `LISTEN_ADDR` | `:8080` | 进程监听地址；Compose 中固定为 `:8080` |
| `UPSTREAM_BASE_URL` | `http://new-api:3000` | New API 上游地址 |
| `TRACE_REQUEST_ID_HEADER` | `X-Trace-Id` | trace ID 请求头；缺失时代理自动生成 |
| `TRACE_MAX_CAPTURE_BYTES` | `1048576` | 请求体和响应体各自的最大捕获字节数 |
| `TRACE_FLUSH_INTERVAL` | `1s` | 反向代理流式刷新间隔，支持 Go duration 格式 |
| `TRACE_QUEUE_SIZE` | `256` | 异步 trace 队列容量；队列满时丢弃 trace，不阻塞业务请求 |
| `TRACE_WORKERS` | `4` | Langfuse 异步发送 worker 数量 |
| `TRACE_CAPTURE_HEADERS` | `false` | 是否记录脱敏后的请求头和响应头 |
| `TRACE_RECORD_ALL_PATHS` | `false` | 是否追踪所有 HTTP 路径 |
| `TRACE_AUTH_HASH_SALT` | 空 | Authorization 哈希盐，生产环境必须设置 |
| `LANGFUSE_ENABLED` | 自动判断；Compose 为 `false` | 是否启用 Langfuse；启用时三个连接参数必须完整 |
| `LANGFUSE_HOST` | 空 | Langfuse 地址，不要以 `/` 结尾 |
| `LANGFUSE_PUBLIC_KEY` | 空 | Langfuse 项目 Public Key |
| `LANGFUSE_SECRET_KEY` | 空 | Langfuse 项目 Secret Key |
| `LANGFUSE_ENVIRONMENT` | `production` | 写入 Langfuse 的 environment |
| `LANGFUSE_SESSION_HEADER` | `X-Langfuse-Session-Id` | 从请求头读取 Langfuse session ID 的字段名 |

Session ID 的优先级为请求体 `client_metadata.session_id`、请求体 `session_id`、指定请求头。均不存在时，代理使用 `Authorization 哈希 + model + 首条 user 消息` 计算稳定的 SHA-256 session ID：同一调用方、同一模型且首条用户消息相同的多轮请求会自动合并到同一个 Langfuse Session；非 chat 请求使用固定的 `non-chat` 指纹。没有 Authorization 时不自动生成 session。

## 启动与验证

构建并启动：

```bash
docker compose up -d --build
```

健康检查：

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/_trace_proxy/health
```

正常响应类似：

```json
{
  "ok": true,
  "upstream": "http://new-api:3000",
  "langfuse": true,
  "trace_queue_depth": 0,
  "trace_queue_capacity": 256,
  "trace_dropped": 0
}
```

切换 Nginx 前，直接通过代理发送一次真实请求：

```bash
curl --noproxy '*' -sS http://127.0.0.1:45003/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer YOUR_NEW_API_TOKEN' \
  -H 'X-Langfuse-Session-Id: validation-session' \
  -d '{
    "model": "YOUR_MODEL",
    "messages": [{"role": "user", "content": "hello"}],
    "stream": false
  }'
```

确认请求正常返回，并在 Langfuse 项目中出现对应 trace。

## 接入 Nginx

验证完成后，将原来指向 New API 宿主机端口的 upstream 改为代理端口：

```nginx
upstream new_api_gateway {
    server 127.0.0.1:45003;
    keepalive 32;
}
```

然后检查并重载：

```bash
sudo nginx -t
sudo systemctl reload nginx
```

回滚时只需把 upstream 改回 New API 原端口并再次重载 Nginx。代理不会修改 New API 的用户、令牌、渠道或计费数据。

## 运行特性

- Langfuse 写入在后台执行，不会等待写入完成后才向客户端返回响应。
- 队列满时会优先保证代理请求，丢弃 trace，并在日志和健康接口的 `trace_dropped` 中体现。
- Langfuse 请求超时为 10 秒；失败只记录日志，不重试，也不会回退到本地存储。
- 只有客户端完整读取并关闭响应后，trace 才会完成并进入发送队列。客户端中途断开时，流式响应内容可能不完整。
- 当 `LANGFUSE_ENABLED=false` 时，代理仍正常转发流量，但不会保存或发送任何 trace。

## 常用命令

```bash
docker compose ps
docker compose logs -f trace-llm-proxy
docker compose restart trace-llm-proxy
docker compose down
make test
```

## 故障排查

代理返回 `502`：

- 检查 New API 是否正常运行。
- 检查 `new-api_new-api-network` 是否存在，以及两个容器是否加入同一网络。
- 检查 `UPSTREAM_BASE_URL` 是否能从代理容器访问。

Langfuse 没有 trace：

- 确认 `LANGFUSE_ENABLED=true`。
- 检查 Host、Public Key 和 Secret Key。
- 查看 `docker compose logs trace-llm-proxy` 中的 `langfuse sink error`。
- 检查健康接口的队列深度和丢弃计数。
- 确认请求路径属于默认 LLM 路径，或临时启用 `TRACE_RECORD_ALL_PATHS=true`。
- 确认客户端完整读取了响应或 SSE 流。

## 安全与隐私

trace 包含 prompt 和模型响应，可能含有个人信息或业务机密。部署前应确认采集合法性，并在 Langfuse 中设置访问控制和保留策略。生产环境必须设置随机的 `TRACE_AUTH_HASH_SALT`；除非确有需要，不建议开启请求头采集。

宿主机端口默认只绑定 `127.0.0.1`，对外流量应继续通过 Nginx。`.env` 中包含 Langfuse Secret Key，不要提交到版本库。
