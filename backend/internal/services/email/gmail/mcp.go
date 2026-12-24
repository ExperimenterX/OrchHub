package gmail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// MCP server: the single sanctioned gateway to Gmail. It exposes read-only tools. OAuth tokens are
// resolved server-side by account id and never appear in tool inputs or outputs. Every call verifies
// that the account belongs to the stated user.

const (
	errAuthTag     = "ERR_AUTH"
	errRateTag     = "ERR_RATE_LIMIT:"
	errHistoryTag  = "ERR_HISTORY_EXPIRED"
	errNotFoundTag = "ERR_NOT_FOUND"
)

func NewMCPServer(pool *pgxpool.Pool, f Factory) *server.MCPServer {
	s := server.NewMCPServer("orchhub-gmail", "1.0.0")

	resolve := func(ctx context.Context, req mcp.CallToolRequest) (Client, *mcp.CallToolResult) {
		uid, err1 := uuid.Parse(req.GetString("user_id", ""))
		aid, err2 := uuid.Parse(req.GetString("account_id", ""))
		if err1 != nil || err2 != nil {
			return nil, mcp.NewToolResultError("user_id and account_id (uuid) are required")
		}
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM connected_accounts WHERE id=$1 AND user_id=$2 AND provider='gmail')`, aid, uid).Scan(&ok); err != nil || !ok {
			return nil, mcp.NewToolResultError(errNotFoundTag + ": account not found for user")
		}
		c, err := f.ForAccount(ctx, aid)
		if err != nil {
			return nil, toolErr(err)
		}
		return c, nil
	}
	idArgs := []mcp.ToolOption{
		mcp.WithString("user_id", mcp.Required(), mcp.Description("OrchHub user id (uuid)")),
		mcp.WithString("account_id", mcp.Required(), mcp.Description("Connected Gmail account id (uuid)")),
	}
	tool := func(name, desc string, extra ...mcp.ToolOption) mcp.Tool {
		opts := append([]mcp.ToolOption{mcp.WithDescription(desc)}, idArgs...)
		return mcp.NewTool(name, append(opts, extra...)...)
	}
	wrap := func(fn func(ctx context.Context, c Client, req mcp.CallToolRequest) (any, error)) server.ToolHandlerFunc {
		return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, bad := resolve(ctx, req)
			if bad != nil {
				return bad, nil
			}
			v, err := fn(ctx, c, req)
			if err != nil {
				return toolErr(err), nil
			}
			b, _ := json.Marshal(v)
			return mcp.NewToolResultText(string(b)), nil
		}
	}

	s.AddTool(tool("gmail_get_profile", "Read-only: mailbox address and current history id"),
		wrap(func(ctx context.Context, c Client, _ mcp.CallToolRequest) (any, error) {
			e, h, err := c.Profile(ctx)
			return map[string]string{"email": e, "history_id": h}, err
		}))
	s.AddTool(tool("gmail_search_messages", "Read-only: search messages (Gmail query syntax), paginated; returns ids only",
		mcp.WithString("query", mcp.Required(), mcp.Description("Gmail search query")),
		mcp.WithString("page_token"), mcp.WithNumber("page_size")),
		wrap(func(ctx context.Context, c Client, r mcp.CallToolRequest) (any, error) {
			ps := r.GetInt("page_size", 50)
			if ps < 1 || ps > 100 {
				ps = 50
			}
			return c.Search(ctx, r.GetString("query", ""), r.GetString("page_token", ""), ps)
		}))
	s.AddTool(tool("gmail_get_message", "Read-only: one message with metadata and truncated plain-text body",
		mcp.WithString("message_id", mcp.Required())),
		wrap(func(ctx context.Context, c Client, r mcp.CallToolRequest) (any, error) {
			return c.GetMessage(ctx, r.GetString("message_id", ""))
		}))
	s.AddTool(tool("gmail_get_thread", "Read-only: all messages in a thread",
		mcp.WithString("thread_id", mcp.Required())),
		wrap(func(ctx context.Context, c Client, r mcp.CallToolRequest) (any, error) {
			return c.GetThread(ctx, r.GetString("thread_id", ""))
		}))
	s.AddTool(tool("gmail_list_history", "Read-only: messages added since a history id (incremental sync)",
		mcp.WithString("start_history_id", mcp.Required()), mcp.WithString("page_token")),
		wrap(func(ctx context.Context, c Client, r mcp.CallToolRequest) (any, error) {
			return c.History(ctx, r.GetString("start_history_id", ""), r.GetString("page_token", ""))
		}))
	return s
}

func toolErr(err error) *mcp.CallToolResult {
	var rl *RateLimitError
	switch {
	case errors.Is(err, ErrAuth):
		return mcp.NewToolResultError(errAuthTag)
	case errors.Is(err, ErrHistoryExpired):
		return mcp.NewToolResultError(errHistoryTag)
	case errors.Is(err, ErrNotFound):
		return mcp.NewToolResultError(errNotFoundTag)
	case errors.As(err, &rl):
		return mcp.NewToolResultError(errRateTag + strconv.FormatInt(rl.RetryAfter.Milliseconds(), 10))
	}
	return mcp.NewToolResultError("ERR_PROVIDER: " + err.Error())
}

func fromToolErr(text string) error {
	switch {
	case strings.HasPrefix(text, errAuthTag):
		return ErrAuth
	case strings.HasPrefix(text, errHistoryTag):
		return ErrHistoryExpired
	case strings.HasPrefix(text, errNotFoundTag):
		return ErrNotFound
	case strings.HasPrefix(text, errRateTag):
		ms, _ := strconv.ParseInt(strings.TrimPrefix(text, errRateTag), 10, 64)
		return &RateLimitError{RetryAfter: time.Duration(ms) * time.Millisecond}
	}
	return &ProviderError{Msg: text}
}

// MCPConn is a shared in-process MCP client session.
type MCPConn struct{ c *client.Client }

func ConnectMCP(ctx context.Context, s *server.MCPServer) (*MCPConn, error) {
	c, err := client.NewInProcessClient(s)
	if err != nil {
		return nil, err
	}
	if err := c.Start(ctx); err != nil {
		return nil, err
	}
	req := mcp.InitializeRequest{}
	req.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	req.Params.ClientInfo = mcp.Implementation{Name: "orchhub-sync", Version: "1.0.0"}
	if _, err := c.Initialize(ctx, req); err != nil {
		return nil, err
	}
	return &MCPConn{c: c}, nil
}

// For returns a gmail.Client scoped to (user, account) that talks to Gmail only through MCP tools.
func (m *MCPConn) For(userID, accountID uuid.UUID) Client {
	return &mcpClient{conn: m, uid: userID.String(), aid: accountID.String()}
}

type mcpClient struct {
	conn     *MCPConn
	uid, aid string
}

func (m *mcpClient) call(ctx context.Context, tool string, args map[string]any, out any) error {
	args["user_id"], args["account_id"] = m.uid, m.aid
	req := mcp.CallToolRequest{}
	req.Params.Name = tool
	req.Params.Arguments = args
	res, err := m.conn.c.CallTool(ctx, req)
	if err != nil {
		return &ProviderError{Msg: err.Error()}
	}
	var text string
	for _, c := range res.Content {
		if t, ok := mcp.AsTextContent(c); ok {
			text += t.Text
		}
	}
	if res.IsError {
		return fromToolErr(text)
	}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		return fmt.Errorf("decode %s result: %w", tool, err)
	}
	return nil
}

func (m *mcpClient) Profile(ctx context.Context) (string, string, error) {
	var raw map[string]string
	if err := m.call(ctx, "gmail_get_profile", map[string]any{}, &raw); err != nil {
		return "", "", err
	}
	return raw["email"], raw["history_id"], nil
}
func (m *mcpClient) Search(ctx context.Context, q, pt string, ps int) (*SearchPage, error) {
	var p SearchPage
	err := m.call(ctx, "gmail_search_messages", map[string]any{"query": q, "page_token": pt, "page_size": ps}, &p)
	return &p, err
}
func (m *mcpClient) GetMessage(ctx context.Context, id string) (*Message, error) {
	var msg Message
	err := m.call(ctx, "gmail_get_message", map[string]any{"message_id": id}, &msg)
	return &msg, err
}
func (m *mcpClient) GetThread(ctx context.Context, id string) ([]Message, error) {
	var out []Message
	err := m.call(ctx, "gmail_get_thread", map[string]any{"thread_id": id}, &out)
	return out, err
}
func (m *mcpClient) History(ctx context.Context, start, pt string) (*HistoryPage, error) {
	var p HistoryPage
	err := m.call(ctx, "gmail_list_history", map[string]any{"start_history_id": start, "page_token": pt}, &p)
	return &p, err
}
