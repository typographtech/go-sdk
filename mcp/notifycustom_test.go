// Copyright 2026 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by the license
// that can be found in the LICENSE file.

package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The notimux fork delta's contract (FORK.md in typographtech/notimux):
// a custom method handler can emit notifications mid-request via
// ServerSession.Notify, they land on that request's response stream
// (Streamable HTTP: the SSE stream, before the final result frame), and
// RequestID recovers the request's JSON-RPC id for correlation.

type forkStreamParams struct {
	ParamsBase
	Kind string `json:"kind"`
}

type forkStreamResult struct {
	ResultBase
	// The events conventions label results explicitly; the SDK's
	// automatic annotation only applies to its own result types.
	ResultType string `json:"resultType"`
}

type forkNotifyParams struct {
	ParamsBase
	Cursor string `json:"cursor"`
}

// rawSSEClient hand-drives the Streamable HTTP transport: initialize,
// notifications/initialized, then a call whose SSE frames are read
// directly. It exists because the SDK client cannot receive custom
// notifications yet.
type rawSSEClient struct {
	t        *testing.T
	base     string
	client   *http.Client
	session  string
	nextID   int64
	protocol string
}

func newRawSSEClient(t *testing.T, baseURL string) *rawSSEClient {
	return &rawSSEClient{t: t, base: baseURL, client: &http.Client{}, protocol: "2026-07-28"}
}

func (c *rawSSEClient) post(body any, extra ...string) *http.Response {
	c.t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		c.t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, c.base, bytes.NewReader(data))
	if err != nil {
		c.t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", c.protocol)
	// The caller supplies the method header via extra pairs.
	for i := 0; i+1 < len(extra); i += 2 {
		req.Header.Set(extra[i], extra[i+1])
	}
	if c.session != "" {
		req.Header.Set("Mcp-Session-Id", c.session)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("post: %v", err)
	}
	return resp
}

// initialize performs the modern (SEP-2575) handshake: server/discover
// on a stateless server — no session id.
func (c *rawSSEClient) initialize(ctx context.Context) {
	c.t.Helper()
	c.nextID = 1
	body := map[string]any{
		"jsonrpc": "2.0",
		"id":      c.nextID,
		"method":  "server/discover",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion":    c.protocol,
				"io.modelcontextprotocol/clientInfo":         map[string]any{"name": "raw-sse-test", "version": "0"},
				"io.modelcontextprotocol/clientCapabilities": map[string]any{},
			},
		},
	}
	resp := c.post(body, "Mcp-Method", "server/discover")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		c.t.Fatalf("discover status = %d, body: %s", resp.StatusCode, data)
	}
	msg := c.readMessage(resp.Body)
	res, ok := msg["result"].(map[string]any)
	if !ok {
		c.t.Fatalf("discover response: %v", msg)
	}
	supported, _ := res["supportedVersions"].([]any)
	found := false
	for _, v := range supported {
		if v == c.protocol {
			found = true
		}
	}
	if !found {
		c.t.Fatalf("server does not support %s: %v", c.protocol, supported)
	}
	if _, ok := res["capabilities"].(map[string]any); !ok {
		c.t.Fatalf("discover result missing capabilities: %v", res)
	}
}

// callPOST issues a call and returns the raw response for SSE reading.
func (c *rawSSEClient) callPOST(ctx context.Context, method string, params any) *http.Response {
	c.t.Helper()
	c.nextID++
	if params == nil {
		params = map[string]any{}
	}
	if m, ok := params.(map[string]any); ok {
		// SEP-2575: every request on a 2026-07-28 session carries the
		// protocol version and client capabilities in _meta.
		meta, _ := m["_meta"].(map[string]any)
		if meta == nil {
			meta = map[string]any{}
			m["_meta"] = meta
		}
		meta["io.modelcontextprotocol/protocolVersion"] = c.protocol
		if _, ok := meta["io.modelcontextprotocol/clientCapabilities"]; !ok {
			meta["io.modelcontextprotocol/clientCapabilities"] = map[string]any{}
		}
	}
	body := map[string]any{
		"jsonrpc": "2.0",
		"id":      c.nextID,
		"method":  method,
		"params":  params,
	}
	resp := c.post(body, "Mcp-Method", method)
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		c.t.Fatalf("%s status = %d, body: %s", method, resp.StatusCode, data)
	}
	return resp
}

// readMessage reads one JSON-RPC message, from either a plain JSON body
// or an SSE stream.
func (c *rawSSEClient) readMessage(r io.Reader) map[string]any {
	c.t.Helper()
	data, err := io.ReadAll(r)
	if err != nil {
		c.t.Fatalf("read body: %v", err)
	}
	if msg, ok := c.maybeFrame(data); ok {
		return msg
	}
	var msg map[string]any
	if err := json.Unmarshal(data, &msg); err != nil {
		c.t.Fatalf("bad message %q: %v", data, err)
	}
	return msg
}

// readSSEFrame reads the next data: frame from an SSE stream. Other SSE
// lines (event:, comments, blank boundaries) are skipped.
func (c *rawSSEClient) readSSEFrame(r *bufio.Reader) map[string]any {
	c.t.Helper()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			c.t.Fatalf("read SSE: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" || strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") {
			continue
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			c.t.Fatalf("unexpected SSE line %q", line)
		}
		var msg map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(data)), &msg); err != nil {
			c.t.Fatalf("bad frame %q: %v", data, err)
		}
		return msg
	}
}

// maybeFrame reports whether the body bytes are an SSE stream, returning
// the first frame's message if so.
func (c *rawSSEClient) maybeFrame(data []byte) (map[string]any, bool) {
	if !bytes.Contains(data, []byte("data:")) {
		return nil, false
	}
	msg := map[string]any{}
	for _, line := range strings.Split(string(data), "\n") {
		if d, ok := strings.CutPrefix(strings.TrimRight(line, "\r"), "data:"); ok {
			if err := json.Unmarshal([]byte(strings.TrimSpace(d)), &msg); err == nil && len(msg) > 0 {
				return msg, true
			}
		}
	}
	return nil, false
}

func TestNotifyCustomNotificationsStreamableHTTP(t *testing.T) {
	ctx := context.Background()

	server := NewServer(testImpl, nil)
	err := AddReceivingCustomMethod(server, "events/stream",
		func(ctx context.Context, ss *ServerSession, params *forkStreamParams) (*forkStreamResult, error) {
			id, ok := RequestID(ctx)
			if !ok {
				t.Error("RequestID: no id in handler context")
			}
			send := func(method, cursor string) error {
				p := &forkNotifyParams{Cursor: cursor}
				p.SetMeta(map[string]any{"io.modelcontextprotocol/subscriptionId": id.Raw()})
				return ss.Notify(ctx, method, p)
			}
			if err := send("notifications/events/active", "pos_0"); err != nil {
				t.Errorf("active notify: %v", err)
			}
			if err := send("notifications/events/event", "pos_1"); err != nil {
				t.Errorf("event notify: %v", err)
			}
			res := &forkStreamResult{ResultType: "complete"}
			res.SetMeta(map[string]any{"io.modelcontextprotocol/subscriptionId": id.Raw()})
			return res, nil
		})
	if err != nil {
		t.Fatalf("register custom method: %v", err)
	}

	handler := NewStreamableHTTPHandler(func(*http.Request) *Server { return server }, &StreamableHTTPOptions{Stateless: true})
	ts := httptest.NewServer(handler)
	defer ts.Close()

	client := newRawSSEClient(t, ts.URL)
	client.initialize(ctx)

	resp := client.callPOST(ctx, "events/stream", map[string]any{"kind": "watch"})
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("events/stream content type = %q, want SSE", ct)
	}

	reader := bufio.NewReader(resp.Body)
	// Frame order: active, event, then the final result for the call.
	active := client.readSSEFrame(reader)
	if active["method"] != "notifications/events/active" {
		t.Fatalf("first frame = %v, want notifications/events/active", active)
	}
	meta := frameMeta(t, active)
	if meta["io.modelcontextprotocol/subscriptionId"] != float64(2) {
		t.Fatalf("active _meta.subscriptionId = %v, want 2", meta)
	}
	if cursorOf(t, active) != "pos_0" {
		t.Fatalf("active cursor = %v", active)
	}

	event := client.readSSEFrame(reader)
	if event["method"] != "notifications/events/event" {
		t.Fatalf("second frame = %v", event)
	}
	meta = frameMeta(t, event)
	if meta["io.modelcontextprotocol/subscriptionId"] != float64(2) {
		t.Fatalf("event _meta.subscriptionId = %v", meta)
	}
	if cursorOf(t, event) != "pos_1" {
		t.Fatalf("event cursor = %v", event)
	}

	final := client.readSSEFrame(reader)
	res, ok := final["result"].(map[string]any)
	if !ok {
		t.Fatalf("final frame is not a result: %v", final)
	}
	if final["id"] != float64(2) {
		t.Fatalf("final id = %v, want 2", final["id"])
	}
	if res["resultType"] != "complete" {
		t.Fatalf("final resultType = %v", res)
	}
	// The final frame carries the subscription id too (per the
	// extension conventions the caller implements).
	if rm := frameMeta(t, final); rm["io.modelcontextprotocol/subscriptionId"] != float64(2) {
		t.Fatalf("final _meta.subscriptionId = %v", rm)
	}
}

func frameMeta(t *testing.T, msg map[string]any) map[string]any {
	t.Helper()
	params, ok := msg["params"].(map[string]any)
	if !ok {
		if res, ok := msg["result"].(map[string]any); ok {
			params = res
		} else {
			t.Fatalf("frame has no params/result: %v", msg)
		}
	}
	meta, _ := params["_meta"].(map[string]any)
	return meta
}

func cursorOf(t *testing.T, msg map[string]any) string {
	t.Helper()
	params, ok := msg["params"].(map[string]any)
	if !ok {
		t.Fatalf("frame has no params: %v", msg)
	}
	cursor, _ := params["cursor"].(string)
	return cursor
}

func TestRequestIDOutsideHandler(t *testing.T) {
	if _, ok := RequestID(context.Background()); ok {
		t.Fatal("RequestID should be absent outside a handler context")
	}
}
