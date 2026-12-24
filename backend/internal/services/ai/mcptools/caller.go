package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// Caller is the in-process MCP client the agent uses to invoke the tools. The Run is bound to the call's context
// here, by the AI Service, never by the model.
type Caller struct {
	c     *client.Client
	mu    sync.RWMutex
	tools []ToolSpec // discovered through MCP tools/list
	names map[string]bool
}

// Connect starts an in-process MCP session with srv.
func Connect(ctx context.Context, srv *server.MCPServer) (*Caller, error) {
	c, err := client.NewInProcessClient(srv)
	if err != nil {
		return nil, err
	}
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	req := mcp.InitializeRequest{}
	req.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	req.Params.ClientInfo = mcp.Implementation{Name: "orchhub-ai-agent", Version: "1.0.0"}
	if _, err := c.Initialize(ctx, req); err != nil {
		return nil, err
	}
	cl := &Caller{c: c}
	if err := cl.Discover(ctx); err != nil {
		return nil, fmt.Errorf("mcp tools/list: %w", err)
	}
	return cl, nil
}

// Discover asks the MCP server for its tools (tools/list, following pagination) and caches the result. The agent
// offers a model exactly what the server advertises; Specs (the package variable) is only the server-side
// registration source. Call it again to refresh after the server's tool set changed.
func (c *Caller) Discover(ctx context.Context) error {
	res, err := c.c.ListTools(ctx, mcp.ListToolsRequest{})
	if err != nil {
		return err
	}
	out := make([]ToolSpec, 0, len(res.Tools))
	names := make(map[string]bool, len(res.Tools))
	for _, t := range res.Tools {
		b, err := json.Marshal(t)
		if err != nil {
			return err
		}
		var wire struct {
			Schema json.RawMessage `json:"inputSchema"`
		}
		if err := json.Unmarshal(b, &wire); err != nil {
			return err
		}
		out = append(out, ToolSpec{Name: t.Name, Description: t.Description, Schema: dropEmptyRequired(wire.Schema)})
		names[t.Name] = true
	}
	c.mu.Lock()
	c.tools, c.names = out, names
	c.mu.Unlock()
	return nil
}

// Specs lists the tools offered to a model: the discovered (tools/list) set.
func (c *Caller) Specs() []ToolSpec {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]ToolSpec(nil), c.tools...)
}

func (c *Caller) has(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.names[name]
}

// Result is a tool outcome as seen by the model.
type Result struct {
	OK        bool
	Code      string
	Message   string
	Transient bool // infrastructure failure; the run must be retried rather than handed back to the model
	Data      map[string]any
	Raw       string // JSON given back to the model
}

// Call invokes a tool for run. Arguments are exactly what the model supplied (validated by the tool).
func (c *Caller) Call(ctx context.Context, run *Run, name string, args map[string]any) Result {
	if !c.has(name) { // a tool that was never advertised: rejected without reaching the server
		return Result{Code: CodeInvalid, Message: "unknown tool " + name, Raw: fmt.Sprintf(`{"ok":false,"code":%q,"message":"unknown tool"}`, CodeInvalid)}
	}
	req := mcp.CallToolRequest{}
	req.Params.Name = name
	req.Params.Arguments = args
	res, err := c.c.CallTool(WithRun(ctx, run), req)
	if err != nil {
		if msg := err.Error(); strings.Contains(msg, "not found") || strings.Contains(msg, "invalid params") {
			// the model asked for a tool that does not exist: a rejected call, not an outage
			return Result{Code: CodeInvalid, Message: msg, Raw: fmt.Sprintf(`{"ok":false,"code":%q}`, CodeInvalid)}
		}
		return Result{Code: CodeUnavailable, Message: err.Error(), Transient: true, Raw: fmt.Sprintf(`{"ok":false,"code":%q}`, CodeUnavailable)}
	}
	text := ""
	for _, ct := range res.Content {
		if t, ok := ct.(mcp.TextContent); ok {
			text += t.Text
		}
	}
	var data map[string]any
	_ = json.Unmarshal([]byte(text), &data)
	out := Result{Data: data, Raw: text}
	if res.IsError {
		out.Code, _ = data["code"].(string)
		out.Message, _ = data["message"].(string)
		out.Transient, _ = data["transient"].(bool)
		if out.Code == "" { // the MCP layer itself rejected the call (e.g. unknown tool)
			out.Code, out.Message = CodeInvalid, text
		}
		return out
	}
	out.OK, _ = data["ok"].(bool)
	if !out.OK {
		out.Code, _ = data["code"].(string)
		out.Message, _ = data["message"].(string)
	}
	return out
}

// dropEmptyRequired removes the `"required": []` that the MCP library adds to schemas without required properties
// (an empty required list is rejected by some strict JSON-Schema consumers).
func dropEmptyRequired(raw json.RawMessage) json.RawMessage {
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return raw
	}
	if r, ok := m["required"]; ok && strings.TrimSpace(string(r)) == "[]" {
		delete(m, "required")
		if b, err := json.Marshal(m); err == nil {
			return b
		}
	}
	return raw
}
