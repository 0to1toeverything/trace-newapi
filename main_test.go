package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestProxyForwardsAndWritesTraceFile(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Fatalf("authorization header not forwarded")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(body, []byte(`"model":"gpt-test"`)) {
			t.Fatalf("request body not forwarded: %s", string(body))
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("OpenAI-Request-ID", "upstream-123")
		_, _ = w.Write([]byte(`{"id":"cmpl_1","choices":[{"message":{"role":"assistant","content":"hello"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
	}))
	defer upstream.Close()

	dir := t.TempDir()
	server := newTestProxy(t, upstream.URL, dir)
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-token")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	_, _ = io.ReadAll(resp.Body)

	rec := readOnlyTrace(t, dir)
	if rec.Model != "gpt-test" {
		t.Fatalf("model not captured: %q", rec.Model)
	}
	if rec.AuthHash == "" || strings.Contains(rec.AuthHash, "test-token") {
		t.Fatalf("auth hash not captured safely: %q", rec.AuthHash)
	}
	if got := rec.ProviderMetadata["Openai-Request-Id"]; got != "upstream-123" {
		t.Fatalf("upstream request id not captured: %q", got)
	}
	if rec.Usage["total_tokens"].(float64) != 5 {
		t.Fatalf("usage not captured: %#v", rec.Usage)
	}
}

func TestProxyCapturesStreamingSSE(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"llo\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer upstream.Close()

	dir := t.TempDir()
	server := newTestProxy(t, upstream.URL, dir)
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-stream","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), "data: [DONE]") {
		t.Fatalf("stream response not forwarded: %s", string(body))
	}

	rec := readOnlyTrace(t, dir)
	response, ok := rec.ResponseBody.(map[string]any)
	if !ok {
		t.Fatalf("response body not parsed: %#v", rec.ResponseBody)
	}
	if response["text"] != "hello" {
		t.Fatalf("stream text not captured: %#v", response)
	}
	if rec.Usage["total_tokens"].(float64) != 2 {
		t.Fatalf("stream usage not captured: %#v", rec.Usage)
	}
}

func TestLangfuseSendDoesNotDelayResponse(t *testing.T) {
	releaseLangfuse := make(chan struct{})
	langfuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-releaseLangfuse
		w.WriteHeader(http.StatusOK)
	}))
	defer langfuse.Close()
	defer close(releaseLangfuse)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl_1","choices":[{"message":{"role":"assistant","content":"hello"}}]}`))
	}))
	defer upstream.Close()

	cfg := config{
		ListenAddr:        defaultListenAddr,
		UpstreamBaseURL:   upstream.URL,
		RequestIDHeader:   defaultRequestIDHeader,
		MaxCaptureBytes:   defaultMaxCaptureBytes,
		FlushInterval:     time.Millisecond,
		FileEnabled:       false,
		LangfuseEnabled:   true,
		LangfuseHost:      langfuse.URL,
		LangfusePublicKey: "pk-test",
		LangfuseSecretKey: "sk-test",
		TraceQueueSize:    1,
		TraceWorkers:      1,
	}
	proxy, err := newProxyServer(cfg, mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(proxy)
	defer server.Close()

	client := &http.Client{Timeout: 500 * time.Millisecond}
	started := time.Now()
	resp, err := client.Post(server.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"gpt-test"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if elapsed := time.Since(started); elapsed > 250*time.Millisecond {
		t.Fatalf("response waited on langfuse send: %s", elapsed)
	}
}

func newTestProxy(t *testing.T, upstreamURL string, traceDir string) *httptest.Server {
	t.Helper()
	cfg := config{
		ListenAddr:        defaultListenAddr,
		UpstreamBaseURL:   upstreamURL,
		RequestIDHeader:   defaultRequestIDHeader,
		MaxCaptureBytes:   defaultMaxCaptureBytes,
		FlushInterval:     time.Millisecond,
		FileEnabled:       true,
		TraceLogDir:       traceDir,
		LangfuseEnabled:   false,
		AuthHashSalt:      "test-salt",
		CaptureHeaders:    true,
		LangfusePublicKey: "",
	}
	upstream := mustParseURL(t, upstreamURL)
	proxy, err := newProxyServer(cfg, upstream)
	if err != nil {
		t.Fatal(err)
	}
	return httptest.NewServer(proxy)
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func readOnlyTrace(t *testing.T, dir string) traceRecord {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastErr string
	for time.Now().Before(deadline) {
		rec, ok, errMsg := tryReadOnlyTrace(dir)
		if ok {
			return rec
		}
		lastErr = errMsg
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("trace was not written before deadline: %s", lastErr)
	return traceRecord{}
}

func tryReadOnlyTrace(dir string) (traceRecord, bool, string) {
	files, err := filepath.Glob(filepath.Join(dir, "trace-*.ndjson"))
	if err != nil {
		return traceRecord{}, false, err.Error()
	}
	if len(files) != 1 {
		entries, _ := os.ReadDir(dir)
		return traceRecord{}, false, "expected one trace file, got " + strconv.Itoa(len(files)) + " entries=" + fmt.Sprint(entries)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		return traceRecord{}, false, err.Error()
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 || lines[0] == "" {
		return traceRecord{}, false, "expected one trace line, got " + strconv.Itoa(len(lines))
	}
	var rec traceRecord
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		return traceRecord{}, false, err.Error()
	}
	return rec, true, ""
}
