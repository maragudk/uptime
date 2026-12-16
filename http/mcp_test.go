package http_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"maragu.dev/is"

	"app/servicetest"
)

type check struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	URL        string `json:"url"`
	InboundURL string `json:"inbound_url"`
	Interval   string `json:"interval"`
	Status     string `json:"status"`
	Since      string `json:"since"`
}

type checks struct {
	Checks []check `json:"checks"`
}

// newMCPSession connected to the MCP server of the given base URL.
func newMCPSession(t *testing.T, baseURL string) *mcp.ClientSession {
	t.Helper()

	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: baseURL + "/mcp"}, nil)
	is.NotError(t, err)
	t.Cleanup(func() {
		_ = session.Close()
	})
	return session
}

// callTool and unmarshal its structured output into out, failing the test on a tool error.
func callTool(t *testing.T, session *mcp.ClientSession, name string, args map[string]any, out any) {
	t.Helper()

	res := callToolResult(t, session, name, args)
	if res.IsError {
		t.Fatal("tool error:", textOf(res))
	}

	b, err := json.Marshal(res.StructuredContent)
	is.NotError(t, err)
	is.NotError(t, json.Unmarshal(b, out))
}

func callToolResult(t *testing.T, session *mcp.ClientSession, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()

	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	is.NotError(t, err)
	return res
}

func textOf(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if text, ok := c.(*mcp.TextContent); ok {
			b.WriteString(text.Text)
		}
	}
	return b.String()
}

func TestMCP(t *testing.T) {
	t.Parallel()

	t.Run("lists the tools", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		session := newMCPSession(t, newServer(t, e).URL)

		res, err := session.ListTools(t.Context(), nil)
		is.NotError(t, err)

		var names []string
		for _, tool := range res.Tools {
			names = append(names, tool.Name)
		}
		is.EqualSlice(t, []string{"add_inbound_check", "add_outbound_check", "change_inbound_check", "change_outbound_check", "list_checks", "remove_check"}, names)
	})

	t.Run("adds, lists, changes, and removes checks of both kinds, and the changes survive a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		s := newServer(t, e)
		session := newMCPSession(t, s.URL)

		var outbound check
		callTool(t, session, "add_outbound_check", map[string]any{"url": "https://example.com"}, &outbound)
		is.True(t, strings.HasPrefix(outbound.ID, "c_"), outbound.ID)
		is.Equal(t, "outbound", outbound.Kind)
		is.Equal(t, "https://example.com", outbound.URL)
		is.Equal(t, "up", outbound.Status)
		is.Equal(t, "2026-12-16T12:00:00Z", outbound.Since)

		e.Clock.Advance(time.Second)
		var inbound check
		callTool(t, session, "add_inbound_check", map[string]any{"name": "Backup", "interval": "24h"}, &inbound)
		is.True(t, strings.HasPrefix(inbound.ID, "c_"), inbound.ID)
		is.Equal(t, "inbound", inbound.Kind)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, "24h0m0s", inbound.Interval)
		is.Equal(t, s.URL+"/inbound/"+inbound.ID, inbound.InboundURL)
		is.Equal(t, "", inbound.URL)

		// The inbound URL works
		is.Equal(t, 200, post(t, inbound.InboundURL).StatusCode)

		e.Clock.Advance(time.Second)
		var removed check
		callTool(t, session, "add_inbound_check", map[string]any{"name": "Removed", "interval": "1h"}, &removed)

		callTool(t, session, "change_outbound_check", map[string]any{"id": outbound.ID, "url": "https://example.org"}, &outbound)
		is.Equal(t, "https://example.org", outbound.URL)

		callTool(t, session, "change_inbound_check", map[string]any{"id": inbound.ID, "interval": "48h"}, &inbound)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, "48h0m0s", inbound.Interval)

		callTool(t, session, "change_inbound_check", map[string]any{"id": inbound.ID, "name": "Nightly backup"}, &inbound)
		is.Equal(t, "Nightly backup", inbound.Name)
		is.Equal(t, "48h0m0s", inbound.Interval)

		var removeOutput struct {
			ID string `json:"id"`
		}
		callTool(t, session, "remove_check", map[string]any{"id": removed.ID}, &removeOutput)
		is.Equal(t, removed.ID, removeOutput.ID)

		var list checks
		callTool(t, session, "list_checks", nil, &list)
		is.Equal(t, 2, len(list.Checks))
		is.Equal(t, outbound, list.Checks[0])
		is.Equal(t, inbound, list.Checks[1])

		e.Restart(t)
		s = newServer(t, e)
		session = newMCPSession(t, s.URL)

		callTool(t, session, "list_checks", nil, &list)
		is.Equal(t, 2, len(list.Checks))
		is.Equal(t, outbound, list.Checks[0])
		inbound.InboundURL = s.URL + "/inbound/" + inbound.ID
		is.Equal(t, inbound, list.Checks[1])
	})

	t.Run("lists the status of a check that's down", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		session := newMCPSession(t, newServer(t, e).URL)

		var inbound check
		callTool(t, session, "add_inbound_check", map[string]any{"name": "Backup", "interval": "10m"}, &inbound)
		e.Clock.Advance(20 * time.Minute)
		is.NotError(t, e.Monitor.Tick(t.Context()))

		var list checks
		callTool(t, session, "list_checks", nil, &list)
		is.Equal(t, "down", list.Checks[0].Status)
		is.Equal(t, "2026-12-16T12:11:00Z", list.Checks[0].Since)
	})

	t.Run("returns tool errors for invalid input and unknown checks", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		session := newMCPSession(t, newServer(t, e).URL)

		tests := []struct {
			name string
			args map[string]any
			text string
		}{
			{name: "add_outbound_check", args: map[string]any{"url": "ftp://example.com"}, text: "URL scheme must be http or https"},
			{name: "add_inbound_check", args: map[string]any{"name": "Backup", "interval": "soon"}, text: "invalid interval"},
			{name: "add_inbound_check", args: map[string]any{"name": "Backup", "interval": "30s"}, text: "interval must be at least a minute"},
			{name: "change_inbound_check", args: map[string]any{"id": "c_nope", "name": "Backup"}, text: "check not found"},
			{name: "change_outbound_check", args: map[string]any{"id": "c_nope", "url": "https://example.com"}, text: "check not found"},
			{name: "remove_check", args: map[string]any{"id": "c_nope"}, text: "check not found"},
		}

		for _, test := range tests {
			res := callToolResult(t, session, test.name, test.args)
			is.True(t, res.IsError, test.name)
			is.True(t, strings.Contains(textOf(res), test.text), textOf(res))
		}

		is.Equal(t, 0, len(e.Monitor.GetChecks()))
	})
}
