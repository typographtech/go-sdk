// Copyright 2026 The Go MCP SDK Authors. All rights reserved.
// Use of this source code is governed by the license
// that can be found in the LICENSE file.

// Custom-notification plumbing (notimux fork delta — see FORK.md in
// typographtech/notimux): the minimum surface for a server to emit
// mid-request notifications for protocol extensions whose methods begin
// with "notifications/". No protocol opinions live here; the SDK's
// existing dispatch handles any such method once its method-info is
// known to the sending path.

package mcp

import (
	"context"
	"fmt"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// customNotificationMethods are notification method names a server may
// send. Their entries exist so the sending path accepts them. The
// client-side handlers are drops: a go-sdk client that has not built its
// own receive support silently ignores these notifications, the same
// behavior as for an unknown method.
var customNotificationMethods = []string{
	"notifications/events/active",
	"notifications/events/event",
	"notifications/events/heartbeat",
	"notifications/events/error",
	"notifications/events/terminated",
}

// serverSendingMethodInfos is clientMethodInfos extended with the custom
// notification methods: what a ServerSession may send.
var serverSendingMethodInfos = func() map[string]methodInfo {
	m := maps.Clone(clientMethodInfos)
	for _, name := range customNotificationMethods {
		m[name] = newClientMethodInfo(clientMethod((*Client).ignoreCustomNotification), notification|missingParamsOK)
	}
	return m
}()

// ignoreCustomNotification drops a custom notification on the client
// side. It runs only if a future SDK wires client receipt of these
// methods; today their entries exist solely for the sending path.
func (c *Client) ignoreCustomNotification(context.Context, *ClientRequest[*ParamsBase]) (Result, error) {
	return nil, nil
}

// Notify sends a notification with the given method and params to the
// client on the other side of this session, routed through the sending
// middleware chain like every other server→client message.
//
// Notify is the interim surface for modelcontextprotocol/go-sdk#745
// ("Expose generic SendNotification on ServerSession"); see FORK.md in
// typographtech/notimux. Upstream PRs #844/#898 track the same
// capability — when one lands, this fork retires.
//
// The method must be one the server may send (a known notification
// method, or a custom notification method registered by this package);
// params must be non-nil. If ctx is the context of an in-flight server
// request handler — for example, a custom method handler — the
// notification is routed onto that request's response stream where the
// transport supports it, exactly as the request's final response is.
func (ss *ServerSession) Notify(ctx context.Context, method string, params Params) error {
	if params == nil {
		return fmt.Errorf("mcp: Notify: params must be non-nil")
	}
	return handleNotify(ctx, method, newServerRequest(ss, params))
}

// RequestID returns the JSON-RPC id of the in-flight request whose
// handler context is ctx, if any. Handlers can use it to correlate
// mid-request notifications with the request they answer — for example,
// an extension's subscription id.
func RequestID(ctx context.Context) (jsonrpc.ID, bool) {
	id, ok := ctx.Value(idContextKey{}).(jsonrpc.ID)
	return id, ok
}
