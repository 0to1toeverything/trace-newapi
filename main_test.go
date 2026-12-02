package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestLangfuseReceivesCompletedTrace(t *testing.T) {
	payloads := make(chan map[string]any, 1)
	langfuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode Langfuse payload: %v", err)
		}
		payloads <- payload
		w.WriteHeader(http.StatusOK)
	}))
	defer langfuse.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"hello"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
	}))
	defer upstream.Close()

	cfg := config{
		UpstreamBaseURL:       upstream.URL,
		RequestIDHeader:       defaultRequestIDHeader,
		MaxCaptureBytes:       defaultMaxCaptureBytes,
		FlushInterval:         time.Millisecond,
		TraceQueueSize:        1,
		TraceWorkers:          1,
		LangfuseEnabled:       true,
		LangfuseHost:          langfuse.URL,
		LangfusePublicKey:     "pk-test",
		LangfuseSecretKey:     "sk-test",
		LangfuseEnvironment:   "test",
		LangfuseSessionHeader: "X-Langfuse-Session-Id",
		AuthHashSalt:          "test-salt",
	}
	proxy, err := newProxyServer(cfg, mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(proxy)
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set("X-Langfuse-Session-Id", "session-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	select {
	case payload := <-payloads:
		batch, ok := payload["batch"].([]any)
		if !ok || len(batch) != 2 {
			t.Fatalf("unexpected Langfuse batch: %#v", payload)
		}
		traceEvent := batch[0].(map[string]any)
		traceBody := traceEvent["body"].(map[string]any)
		if traceBody["sessionId"] != "session-123" {
			t.Fatalf("session ID not forwarded: %#v", traceBody)
		}
		if strings.Contains(fmt.Sprint(payload), "Bearer test-token") {
			t.Fatal("raw Authorization token leaked into Langfuse payload")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Langfuse payload was not sent")
	}
}

func TestComputeSessionIDGroupsConversation(t *testing.T) {
	authHash := "caller-hash"
	firstTurn := map[string]any{
		"model": "gpt-test",
		"messages": []any{
			map[string]any{"role": "user", "content": "plan a trip"},
		},
	}
	laterTurn := map[string]any{
		"model": "gpt-test",
		"messages": []any{
			map[string]any{"role": "user", "content": "plan a trip"},
			map[string]any{"role": "assistant", "content": "Where?"},
			map[string]any{"role": "user", "content": "Shanghai"},
		},
	}

	firstID := computeSessionID(authHash, firstTurn)
	if firstID == "" || firstID != computeSessionID(authHash, laterTurn) {
		t.Fatalf("conversation was not grouped: first=%q later=%q", firstID, computeSessionID(authHash, laterTurn))
	}
	if firstID == computeSessionID("another-caller", firstTurn) {
		t.Fatal("different callers received the same session ID")
	}
	if firstID == computeSessionID(authHash, map[string]any{
		"model":    "gpt-test",
		"messages": []any{map[string]any{"role": "user", "content": "another topic"}},
	}) {
		t.Fatal("different first user messages received the same session ID")
	}
}

func TestExplicitSessionIDTakesPrecedence(t *testing.T) {
	rec := &traceRecord{
		AuthHash:    "caller-hash",
		SessionID:   "header-session",
		RequestBody: map[string]any{"model": "gpt-test"},
	}
	fillRequestSummary(rec)
	if rec.SessionID != "header-session" {
		t.Fatalf("header session ID was overwritten: %q", rec.SessionID)
	}

	rec.RequestBody = map[string]any{
		"session_id":      "body-session",
		"client_metadata": map[string]any{"session_id": "metadata-session"},
	}
	fillRequestSummary(rec)
	if rec.SessionID != "metadata-session" {
		t.Fatalf("client metadata session ID did not take precedence: %q", rec.SessionID)
	}
}

func TestProxyForwardsRequest(t *testing.T) {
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

	server := newTestProxy(t, upstream.URL)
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

	server := newTestProxy(t, upstream.URL)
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

func newTestProxy(t *testing.T, upstreamURL string) *httptest.Server {
	t.Helper()
	cfg := config{
		ListenAddr:        defaultListenAddr,
		UpstreamBaseURL:   upstreamURL,
		RequestIDHeader:   defaultRequestIDHeader,
		MaxCaptureBytes:   defaultMaxCaptureBytes,
		FlushInterval:     time.Millisecond,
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
