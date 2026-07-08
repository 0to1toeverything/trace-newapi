package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultListenAddr      = ":8080"
	defaultUpstreamBaseURL = "http://new-api:3000"
	defaultMaxCaptureBytes = 1 << 20
	defaultFlushInterval   = time.Second
	defaultRequestIDHeader = "X-Trace-Id"
	defaultTraceQueueSize  = 256
	defaultTraceWorkers    = 4
)

var hopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

type config struct {
	ListenAddr          string
	UpstreamBaseURL     string
	RequestIDHeader     string
	MaxCaptureBytes     int64
	FlushInterval       time.Duration
	TraceQueueSize      int
	TraceWorkers        int
	FileEnabled         bool
	TraceLogDir         string
	LangfuseEnabled     bool
	LangfuseHost        string
	LangfusePublicKey   string
	LangfuseSecretKey   string
	LangfuseEnvironment string
	AuthHashSalt        string
	CaptureHeaders      bool
	RecordAllPaths      bool
	LangfuseSessionHeader string
}

type proxyServer struct {
	cfg       config
	upstream  *url.URL
	proxy     *httputil.ReverseProxy
	http      *http.Client
	fileSink  *fileSink
	lfSink    *langfuseSink
	recorder  *traceRecorder
	startedAt time.Time
}

type traceRecord struct {
	TraceID             string                 `json:"trace_id"`
	StartedAt           string                 `json:"started_at"`
	EndedAt             string                 `json:"ended_at"`
	DurationMs          int64                  `json:"duration_ms"`
	Method              string                 `json:"method"`
	Path                string                 `json:"path"`
	Query               string                 `json:"query,omitempty"`
	ClientIP            string                 `json:"client_ip,omitempty"`
	UserAgent           string                 `json:"user_agent,omitempty"`
	AuthHash            string                 `json:"auth_hash,omitempty"`
	RequestContentType  string                 `json:"request_content_type,omitempty"`
	ResponseContentType string                 `json:"response_content_type,omitempty"`
	RequestHeaders      map[string][]string    `json:"request_headers,omitempty"`
	ResponseHeaders     map[string][]string    `json:"response_headers,omitempty"`
	Status              int                    `json:"status"`
	Error               string                 `json:"error,omitempty"`
	RequestBytes        int64                  `json:"request_bytes"`
	ResponseBytes       int64                  `json:"response_bytes"`
	RequestTruncated    bool                   `json:"request_truncated"`
	ResponseTruncated   bool                   `json:"response_truncated"`
	Model               string                 `json:"model,omitempty"`
	Stream              *bool                  `json:"stream,omitempty"`
	RequestBody         any                    `json:"request_body,omitempty"`
	ResponseBody        any                    `json:"response_body,omitempty"`
	Usage               map[string]any         `json:"usage,omitempty"`
	ProviderMetadata    map[string]string      `json:"provider_metadata,omitempty"`
	SessionID           string                 `json:"session_id,omitempty"`
	Extra               map[string]interface{} `json:"extra,omitempty"`
	requestCapture      *captureBuffer
	responseCapture     *captureBuffer
}

type captureBuffer struct {
	limit     int64
	buf       bytes.Buffer
	total     int64
	truncated bool
}

func (c *captureBuffer) Write(p []byte) (int, error) {
	c.total += int64(len(p))
	remaining := c.limit - int64(c.buf.Len())
	if remaining > 0 {
		if int64(len(p)) > remaining {
			c.buf.Write(p[:remaining])
			c.truncated = true
		} else {
			c.buf.Write(p)
		}
	} else if len(p) > 0 {
		c.truncated = true
	}
	return len(p), nil
}

func (c *captureBuffer) Bytes() []byte {
	return c.buf.Bytes()
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	upstream, err := url.Parse(cfg.UpstreamBaseURL)
	if err != nil {
		log.Fatalf("invalid upstream url %q: %v", cfg.UpstreamBaseURL, err)
	}

	server, err := newProxyServer(cfg, upstream)
	if err != nil {
		log.Fatalf("init error: %v", err)
	}

	log.Printf("trace-llm-proxy listening on %s, upstream=%s, file=%t, langfuse=%t",
		cfg.ListenAddr, upstream.String(), cfg.FileEnabled, cfg.LangfuseEnabled)

	if err := http.ListenAndServe(cfg.ListenAddr, server); err != nil {
		log.Fatalf("server stopped: %v", err)
	}
}

func loadConfig() (config, error) {
	maxCapture := envInt64("TRACE_MAX_CAPTURE_BYTES", defaultMaxCaptureBytes)
	flushInterval := envDuration("TRACE_FLUSH_INTERVAL", defaultFlushInterval)
	lfHost := strings.TrimRight(envString("LANGFUSE_HOST", envString("LANGFUSE_BASE_URL", "")), "/")
	lfPublic := os.Getenv("LANGFUSE_PUBLIC_KEY")
	lfSecret := os.Getenv("LANGFUSE_SECRET_KEY")
	lfEnabled := envBool("LANGFUSE_ENABLED", lfHost != "" && lfPublic != "" && lfSecret != "")
	if lfEnabled && (lfHost == "" || lfPublic == "" || lfSecret == "") {
		return config{}, errors.New("LANGFUSE_ENABLED=true requires LANGFUSE_HOST, LANGFUSE_PUBLIC_KEY, and LANGFUSE_SECRET_KEY")
	}

	return config{
		ListenAddr:          envString("LISTEN_ADDR", defaultListenAddr),
		UpstreamBaseURL:     strings.TrimRight(envString("UPSTREAM_BASE_URL", defaultUpstreamBaseURL), "/"),
		RequestIDHeader:     envString("TRACE_REQUEST_ID_HEADER", defaultRequestIDHeader),
		MaxCaptureBytes:     maxCapture,
		FlushInterval:       flushInterval,
		TraceQueueSize:      envInt("TRACE_QUEUE_SIZE", defaultTraceQueueSize),
		TraceWorkers:        envInt("TRACE_WORKERS", defaultTraceWorkers),
		FileEnabled:         envBool("TRACE_FILE_ENABLED", true),
		TraceLogDir:         envString("TRACE_LOG_DIR", "/app/traces"),
		LangfuseEnabled:     lfEnabled,
		LangfuseHost:        lfHost,
		LangfusePublicKey:   lfPublic,
		LangfuseSecretKey:   lfSecret,
		LangfuseEnvironment: envString("LANGFUSE_ENVIRONMENT", envString("APP_ENV", "production")),
		AuthHashSalt:        os.Getenv("TRACE_AUTH_HASH_SALT"),
		CaptureHeaders:      envBool("TRACE_CAPTURE_HEADERS", false),
		RecordAllPaths:      envBool("TRACE_RECORD_ALL_PATHS", false),
		LangfuseSessionHeader: envString("LANGFUSE_SESSION_HEADER", "X-Langfuse-Session-Id"),
	}, nil
}

func newProxyServer(cfg config, upstream *url.URL) (*proxyServer, error) {
	s := &proxyServer{
		cfg:       cfg,
		upstream:  upstream,
		http:      &http.Client{Timeout: 10 * time.Second},
		startedAt: time.Now(),
	}

	if cfg.FileEnabled {
		s.fileSink = &fileSink{dir: cfg.TraceLogDir}
		if err := os.MkdirAll(cfg.TraceLogDir, 0750); err != nil {
			return nil, fmt.Errorf("create TRACE_LOG_DIR: %w", err)
		}
	}
	if cfg.LangfuseEnabled {
		s.lfSink = &langfuseSink{
			host:      cfg.LangfuseHost,
			publicKey: cfg.LangfusePublicKey,
			secretKey: cfg.LangfuseSecretKey,
			client:    s.http,
		}
	}
	if s.fileSink != nil || s.lfSink != nil {
		s.recorder = newTraceRecorder(s, cfg.TraceQueueSize, cfg.TraceWorkers)
	}

	rp := httputil.NewSingleHostReverseProxy(upstream)
	rp.FlushInterval = cfg.FlushInterval
	rp.Director = s.directRequest
	rp.ModifyResponse = s.modifyResponse
	rp.ErrorHandler = s.proxyError
	s.proxy = rp

	return s, nil
}

func (s *proxyServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/_trace_proxy/health" {
		s.health(w)
		return
	}

	started := time.Now().UTC()
	traceID := firstNonEmpty(r.Header.Get(s.cfg.RequestIDHeader), r.Header.Get("X-Request-Id"), newID())
	reqCapture := &captureBuffer{limit: s.cfg.MaxCaptureBytes}

	if r.Body != nil {
		r.Body = &captureReadCloser{
			ReadCloser: r.Body,
			onChunk: func(p []byte) {
				_, _ = reqCapture.Write(p)
			},
		}
	}

	rec := &traceRecord{
		TraceID:            traceID,
		StartedAt:          started.Format(time.RFC3339Nano),
		Method:             r.Method,
		Path:               r.URL.Path,
		Query:              r.URL.RawQuery,
		ClientIP:           clientIP(r),
		UserAgent:          r.UserAgent(),
		AuthHash:           hashAuth(r.Header.Get("Authorization"), s.cfg.AuthHashSalt),
		RequestContentType: r.Header.Get("Content-Type"),
		ProviderMetadata:   map[string]string{},
		Extra:              map[string]interface{}{"proxy": "trace-llm-proxy"},
		requestCapture:     reqCapture,
	}
	if s.cfg.CaptureHeaders {
		rec.RequestHeaders = sanitizeHeaders(r.Header)
	}

	ctx := r.Context()
	ctx = withTraceRecord(ctx, rec)
	r = r.WithContext(ctx)
	r.Header.Set(s.cfg.RequestIDHeader, traceID)
	r.Header.Set("X-Request-Id", traceID)

	s.proxy.ServeHTTP(w, r)
}

func (s *proxyServer) health(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	body := map[string]any{
		"ok":         true,
		"started_at": s.startedAt.UTC().Format(time.RFC3339Nano),
		"upstream":   s.upstream.String(),
		"langfuse":   s.cfg.LangfuseEnabled,
		"file":       s.cfg.FileEnabled,
	}
	if s.recorder != nil {
		body["trace_queue_depth"] = s.recorder.Depth()
		body["trace_queue_capacity"] = s.recorder.Cap()
		body["trace_dropped"] = s.recorder.Dropped()
	}
	_ = json.NewEncoder(w).Encode(body)
}

func (s *proxyServer) directRequest(r *http.Request) {
	r.URL.Scheme = s.upstream.Scheme
	r.URL.Host = s.upstream.Host
	r.URL.Path = singleJoiningSlash(s.upstream.Path, r.URL.Path)
	if s.upstream.RawQuery == "" || r.URL.RawQuery == "" {
		r.URL.RawQuery = s.upstream.RawQuery + r.URL.RawQuery
	} else {
		r.URL.RawQuery = s.upstream.RawQuery + "&" + r.URL.RawQuery
	}
	r.Host = s.upstream.Host
	removeHopHeaders(r.Header)
}

func (s *proxyServer) modifyResponse(resp *http.Response) error {
	rec := traceRecordFrom(resp.Request.Context())
	if rec == nil {
		return nil
	}

	rec.Status = resp.StatusCode
	rec.ResponseContentType = resp.Header.Get("Content-Type")
	if s.cfg.CaptureHeaders {
		rec.ResponseHeaders = sanitizeHeaders(resp.Header)
	}
	collectProviderHeaders(resp.Header, rec.ProviderMetadata)

	capture := &captureBuffer{limit: s.cfg.MaxCaptureBytes}
	origBody := resp.Body
	resp.Body = &captureReadCloser{
		ReadCloser: origBody,
		onChunk: func(p []byte) {
			_, _ = capture.Write(p)
		},
		onClose: func() {
			rec.responseCapture = capture
			s.enqueueRecord(rec, "")
		},
	}
	return nil
}

func (s *proxyServer) proxyError(w http.ResponseWriter, r *http.Request, err error) {
	rec := traceRecordFrom(r.Context())
	if rec != nil {
		rec.Status = http.StatusBadGateway
		s.enqueueRecord(rec, err.Error())
	}
	http.Error(w, "upstream proxy error", http.StatusBadGateway)
}

func (s *proxyServer) enqueueRecord(rec *traceRecord, errMsg string) {
	if s.recorder == nil {
		return
	}
	s.recorder.Enqueue(rec, errMsg)
}

func (s *proxyServer) finishRecord(rec *traceRecord, errMsg string) {
	if rec.EndedAt != "" {
		return
	}
	if rec.requestCapture != nil {
		rec.RequestBytes = rec.requestCapture.total
		rec.RequestTruncated = rec.requestCapture.truncated
		rec.RequestBody = decodeBody(rec.requestCapture.Bytes(), rec.RequestContentType, rec.RequestTruncated)
		fillRequestSummary(rec)
		rec.requestCapture = nil
	}
	if rec.responseCapture != nil {
		rec.ResponseBytes = rec.responseCapture.total
		rec.ResponseTruncated = rec.responseCapture.truncated
		rec.ResponseBody = decodeBody(rec.responseCapture.Bytes(), rec.ResponseContentType, rec.ResponseTruncated)
		fillResponseSummary(rec)
		rec.responseCapture = nil
	}
	ended := time.Now().UTC()
	rec.EndedAt = ended.Format(time.RFC3339Nano)
	started, _ := time.Parse(time.RFC3339Nano, rec.StartedAt)
	rec.DurationMs = ended.Sub(started).Milliseconds()
	if errMsg != "" {
		rec.Error = errMsg
	}
	if rec.ProviderMetadata == nil {
		rec.ProviderMetadata = map[string]string{}
	}

	if !s.cfg.RecordAllPaths && !isLLMPath(rec.Path) {
		return
	}
	if s.fileSink != nil {
		if err := s.fileSink.Write(rec); err != nil {
			log.Printf("file sink error trace_id=%s: %v", rec.TraceID, err)
		}
	}
	if s.lfSink != nil {
		if err := s.lfSink.Send(rec, s.cfg.LangfuseEnvironment); err != nil {
			log.Printf("langfuse sink error trace_id=%s: %v", rec.TraceID, err)
		}
	}
}

type traceJob struct {
	rec    *traceRecord
	errMsg string
}

type traceRecorder struct {
	server   *proxyServer
	jobs     chan traceJob
	dropped  atomic.Uint64
	lastWarn atomic.Int64
}

func newTraceRecorder(server *proxyServer, queueSize int, workers int) *traceRecorder {
	if queueSize <= 0 {
		queueSize = defaultTraceQueueSize
	}
	if workers <= 0 {
		workers = defaultTraceWorkers
	}
	recorder := &traceRecorder{
		server: server,
		jobs:   make(chan traceJob, queueSize),
	}
	for i := 0; i < workers; i++ {
		go recorder.run()
	}
	return recorder
}

func (r *traceRecorder) Enqueue(rec *traceRecord, errMsg string) {
	select {
	case r.jobs <- traceJob{rec: rec, errMsg: errMsg}:
	default:
		dropped := r.dropped.Add(1)
		now := time.Now().Unix()
		last := r.lastWarn.Load()
		if now-last >= 30 && r.lastWarn.CompareAndSwap(last, now) {
			log.Printf("trace queue full; dropping trace records dropped=%d queue_depth=%d queue_capacity=%d", dropped, len(r.jobs), cap(r.jobs))
		}
	}
}

func (r *traceRecorder) run() {
	for job := range r.jobs {
		r.server.finishRecord(job.rec, job.errMsg)
	}
}

func (r *traceRecorder) Depth() int {
	return len(r.jobs)
}

func (r *traceRecorder) Cap() int {
	return cap(r.jobs)
}

func (r *traceRecorder) Dropped() uint64 {
	return r.dropped.Load()
}

type captureReadCloser struct {
	io.ReadCloser
	onChunk func([]byte)
	onClose func()
	once    sync.Once
}

func (c *captureReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if n > 0 && c.onChunk != nil {
		c.onChunk(p[:n])
	}
	return n, err
}

func (c *captureReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.once.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
	return err
}

type contextKey string

const traceRecordKey contextKey = "traceRecord"

func withTraceRecord(ctx context.Context, rec *traceRecord) context.Context {
	return context.WithValue(ctx, traceRecordKey, rec)
}

func traceRecordFrom(ctx context.Context) *traceRecord {
	rec, _ := ctx.Value(traceRecordKey).(*traceRecord)
	return rec
}

type fileSink struct {
	dir string
	mu  sync.Mutex
}

func (s *fileSink) Write(rec *traceRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := os.MkdirAll(s.dir, 0750); err != nil {
		return err
	}
	name := "trace-" + time.Now().UTC().Format("20060102") + ".ndjson"
	path := filepath.Join(s.dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
	if err != nil {
		return err
	}
	defer f.Close()

	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return nil
}

type langfuseSink struct {
	host      string
	publicKey string
	secretKey string
	client    *http.Client
}

func (s *langfuseSink) Send(rec *traceRecord, environment string) error {
	input := rec.RequestBody
	output := rec.ResponseBody
	metadata := map[string]any{
		"method":                rec.Method,
		"path":                  rec.Path,
		"query":                 rec.Query,
		"status":                rec.Status,
		"duration_ms":           rec.DurationMs,
		"client_ip":             rec.ClientIP,
		"auth_hash":             rec.AuthHash,
		"request_bytes":         rec.RequestBytes,
		"response_bytes":        rec.ResponseBytes,
		"request_truncated":     rec.RequestTruncated,
		"response_truncated":    rec.ResponseTruncated,
		"provider_metadata":     rec.ProviderMetadata,
		"trace_proxy":           "trace-llm-proxy",
		"request_content_type":  rec.RequestContentType,
		"response_content_type": rec.ResponseContentType,
	}
	if rec.Stream != nil {
		metadata["stream"] = *rec.Stream
	}

	level := "DEFAULT"
	statusMessage := ""
	if rec.Error != "" || rec.Status >= 400 {
		level = "ERROR"
		statusMessage = firstNonEmpty(rec.Error, http.StatusText(rec.Status))
	}

	traceBody := map[string]any{
		"id":          rec.TraceID,
		"name":        "llm-proxy " + rec.Method + " " + rec.Path,
		"timestamp":   rec.StartedAt,
		"userId":      rec.AuthHash,
		"input":       input,
		"output":      output,
		"metadata":    metadata,
		"environment": environment,
		"tags":        []string{"trace-llm-proxy"},
	}
	if rec.SessionID != "" {
		traceBody["sessionId"] = rec.SessionID
	}

	body := map[string]any{
		"batch": []map[string]any{
			{
				"id":        newID(),
				"timestamp": rec.StartedAt,
				"type":      "trace-create",
				"body":      traceBody,
			},
			{
				"id":        newID(),
				"timestamp": rec.EndedAt,
				"type":      "generation-create",
				"body": map[string]any{
					"id":            rec.TraceID + "-generation",
					"traceId":       rec.TraceID,
					"name":          firstNonEmpty(rec.Model, rec.Path),
					"startTime":     rec.StartedAt,
					"endTime":       rec.EndedAt,
					"model":         rec.Model,
					"input":         input,
					"output":        output,
					"usage":         langfuseUsage(rec.Usage),
					"metadata":      metadata,
					"level":         level,
					"statusMessage": statusMessage,
					"environment":   environment,
				},
			},
		},
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, s.host+"/api/public/ingestion", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(s.publicKey, s.secretKey)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("langfuse status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func langfuseUsage(usage map[string]any) map[string]any {
	if usage == nil {
		return nil
	}
	out := map[string]any{}
	if v, ok := numberFromMap(usage, "prompt_tokens", "input_tokens"); ok {
		out["input"] = v
	}
	if v, ok := numberFromMap(usage, "completion_tokens", "output_tokens"); ok {
		out["output"] = v
	}
	if v, ok := numberFromMap(usage, "total_tokens"); ok {
		out["total"] = v
	}
	return out
}

func numberFromMap(m map[string]any, keys ...string) (any, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v, true
		}
	}
	return nil, false
}

func decodeBody(data []byte, contentType string, truncated bool) any {
	if len(data) == 0 {
		return nil
	}
	data = maybeGunzip(data)
	mediaType, _, _ := mime.ParseMediaType(contentType)
	if mediaType == "application/json" || strings.HasSuffix(mediaType, "+json") || looksJSON(data) {
		var v any
		if err := json.Unmarshal(data, &v); err == nil {
			if truncated {
				return map[string]any{"truncated": true, "json": v}
			}
			return v
		}
	}

	if mediaType == "text/event-stream" {
		stream := parseOpenAIStream(string(data))
		if truncated {
			stream["truncated"] = true
		}
		return stream
	}

	if strings.HasPrefix(mediaType, "text/") || mediaType == "" || strings.Contains(mediaType, "json") {
		text := string(data)
		if truncated {
			return map[string]any{"truncated": true, "text": text}
		}
		return text
	}

	return map[string]any{
		"encoding":  "base64",
		"truncated": truncated,
		"data":      base64.StdEncoding.EncodeToString(data),
	}
}

func maybeGunzip(data []byte) []byte {
	if len(data) < 2 || data[0] != 0x1f || data[1] != 0x8b {
		return data
	}
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return data
	}
	defer gr.Close()
	out, err := io.ReadAll(io.LimitReader(gr, defaultMaxCaptureBytes))
	if err != nil {
		return data
	}
	return out
}

func looksJSON(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[')
}

func parseOpenAIStream(raw string) map[string]any {
	var builder strings.Builder
	usage := map[string]any{}
	events := 0

	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "" || payload == "[DONE]" {
			continue
		}
		events++
		var chunk map[string]any
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			continue
		}
		if u, ok := chunk["usage"].(map[string]any); ok && len(u) > 0 {
			usage = u
		}
		appendStreamContent(&builder, chunk)
	}

	result := map[string]any{
		"type":        "text/event-stream",
		"event_count": events,
	}
	if builder.Len() > 0 {
		result["text"] = builder.String()
	}
	if len(usage) > 0 {
		result["usage"] = usage
	}
	return result
}

func appendStreamContent(builder *strings.Builder, chunk map[string]any) {
	choices, ok := chunk["choices"].([]any)
	if !ok || len(choices) == 0 {
		return
	}
	first, ok := choices[0].(map[string]any)
	if !ok {
		return
	}
	if delta, ok := first["delta"].(map[string]any); ok {
		if text, ok := delta["content"].(string); ok {
			builder.WriteString(text)
		}
		if toolCalls, ok := delta["tool_calls"].([]any); ok && len(toolCalls) > 0 {
			b, _ := json.Marshal(toolCalls)
			builder.WriteString(string(b))
		}
	}
	if text, ok := first["text"].(string); ok {
		builder.WriteString(text)
	}
}

func fillRequestSummary(rec *traceRecord) {
	body, ok := rec.RequestBody.(map[string]any)
	if !ok {
		return
	}
	if model, ok := body["model"].(string); ok {
		rec.Model = model
	}
	// Also check request_body.session_id directly
	if sid, ok := body["session_id"].(string); ok {
		rec.SessionID = sid
	}
	if meta, ok := body["client_metadata"].(map[string]any); ok {
		if sid, ok := meta["session_id"].(string); ok {
			rec.SessionID = sid
		}
	}
	if rec.SessionID == "" {
		rec.SessionID = rec.AuthHash
	}
	if stream, ok := body["stream"].(bool); ok {
		rec.Stream = &stream
	}
}

func fillResponseSummary(rec *traceRecord) {
	if body, ok := rec.ResponseBody.(map[string]any); ok {
		if usage, ok := body["usage"].(map[string]any); ok {
			rec.Usage = usage
		}
	}
}

func sanitizeHeaders(headers http.Header) map[string][]string {
	out := map[string][]string{}
	for k, vals := range headers {
		lower := strings.ToLower(k)
		if lower == "authorization" ||
			lower == "cookie" ||
			lower == "set-cookie" ||
			lower == "x-api-key" ||
			strings.Contains(lower, "token") ||
			strings.Contains(lower, "secret") ||
			strings.Contains(lower, "key") {
			out[k] = []string{"[redacted]"}
			continue
		}
		out[k] = append([]string(nil), vals...)
	}
	return out
}

func collectProviderHeaders(headers http.Header, out map[string]string) {
	if out == nil {
		return
	}
	for _, k := range []string{
		"X-Request-Id",
		"Openai-Request-Id",
		"X-Ratelimit-Limit-Requests",
		"X-Ratelimit-Remaining-Requests",
		"X-Ratelimit-Limit-Tokens",
		"X-Ratelimit-Remaining-Tokens",
	} {
		if v := headers.Get(k); v != "" {
			out[k] = v
		}
	}
}

func removeHopHeaders(headers http.Header) {
	for _, h := range hopHeaders {
		headers.Del(h)
	}
}

func singleJoiningSlash(a, b string) string {
	aslash := strings.HasSuffix(a, "/")
	bslash := strings.HasPrefix(b, "/")
	switch {
	case aslash && bslash:
		return a + b[1:]
	case !aslash && !bslash:
		return a + "/" + b
	default:
		return a + b
	}
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		return strings.TrimSpace(parts[0])
	}
	if xrip := r.Header.Get("X-Real-IP"); xrip != "" {
		return xrip
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func hashAuth(auth string, salt string) string {
	auth = strings.TrimSpace(auth)
	if auth == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(salt + auth))
	return hex.EncodeToString(sum[:])
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err == nil {
		return hex.EncodeToString(b)
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

func isLLMPath(path string) bool {
	path = strings.ToLower(path)
	for _, marker := range []string{
		"/chat/completions",
		"/completions",
		"/responses",
		"/messages",
		"/embeddings",
		"/rerank",
		"/images/",
		"/audio/",
	} {
		if strings.Contains(path, marker) {
			return true
		}
	}
	return false
}

func envString(key string, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		switch strings.ToLower(v) {
		case "1", "true", "yes", "y", "on":
			return true
		case "0", "false", "no", "n", "off":
			return false
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			return d
		}
	}
	return def
}
