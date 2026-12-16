package http_test

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"maragu.dev/is"

	apphttp "app/http"
	"app/s4qltest"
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
func newMCPSession(t testing.TB, baseURL string) *mcp.ClientSession {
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
func callTool(t testing.TB, session *mcp.ClientSession, name string, args map[string]any, out any) {
	t.Helper()

	res := callToolResult(t, session, name, args)
	if res.IsError {
		t.Fatal("tool error:", textOf(res))
	}

	b, err := json.Marshal(res.StructuredContent)
	is.NotError(t, err)
	is.NotError(t, json.Unmarshal(b, out))
}

func callToolResult(t testing.TB, session *mcp.ClientSession, name string, args map[string]any) *mcp.CallToolResult {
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

// FuzzMCP calls a tool that adds or changes a check with any arguments, and expects either a tool error
// that changes nothing, or a check with exactly the valid values asked for, which list_checks lists the same.
func FuzzMCP(f *testing.F) {
	m, db := newFuzzMonitor(f)
	s := httptest.NewServer(apphttp.NewServer(apphttp.NewServerOptions{Monitor: m}).Handler())
	f.Cleanup(s.Close)
	session := newMCPSession(f, s.URL)

	var inbound, outbound check
	callTool(f, session, "add_inbound_check", map[string]any{"name": "Backup", "interval": "1h"}, &inbound)
	callTool(f, session, "add_outbound_check", map[string]any{"url": "https://example.com"}, &outbound)

	const (
		addOutbound = iota
		changeOutbound
		addInbound
		changeInbound
	)
	for _, seed := range []struct {
		op   uint8
		a, b string
	}{
		{addOutbound, "https://example.org/health?x=1", ""},
		{addOutbound, "http://:80", ""},
		{addOutbound, "ftp://example.com", ""},
		{addOutbound, "https://me@example.com", ""},
		{addOutbound, "https://exa\x80mple.com", ""},
		{addOutbound, "https://example.com:0", ""},
		{addOutbound, "https://example.com:65535", ""},
		{addOutbound, "https://example.com:65536", ""},
		{addOutbound, "https://example.com/\u0085", ""},
		{changeOutbound, "http://localhost:8080", ""},
		{changeOutbound, "", ""},
		{addInbound, "Nightly backup", "24h"},
		{addInbound, " Backup ", "1m"},
		{addInbound, "Backup", "59.999999999s"},
		{addInbound, "Backup", "8760h"},
		{addInbound, "Backup", "8760h0m1s"},
		{addInbound, "Backup", "9223372036854775807ns"},
		{addInbound, "Backup", "-1h"},
		{addInbound, "Back\x00up", "1h"},
		{addInbound, "Back\u0085up", "1h"},
		{addInbound, "\xff", "1h"},
		{addInbound, "", "1h"},
		{changeInbound, "", ""},
		{changeInbound, "Renamed", "0"},
		{changeInbound, "", "90s"},
		{changeInbound, "\t", "1h0m0.5s"},
	} {
		f.Add(seed.op, seed.a, seed.b)
	}

	f.Fuzz(func(t *testing.T, op uint8, a, b string) {
		var before checks
		callTool(t, session, "list_checks", nil, &before)
		commits := s4qltest.CountCommits(t, db)

		var name string
		var args map[string]any
		existing := check{}
		switch op % 4 {
		case addOutbound:
			name, args = "add_outbound_check", map[string]any{"url": a}
		case changeOutbound:
			name, args, existing = "change_outbound_check", map[string]any{"id": outbound.ID, "url": a}, outbound
		case addInbound:
			name, args = "add_inbound_check", map[string]any{"name": a, "interval": b}
		case changeInbound:
			name, args, existing = "change_inbound_check", map[string]any{"id": inbound.ID, "name": a, "interval": b}, inbound
		}
		// What the server gets, once the arguments are JSON, which has no invalid UTF-8
		a, b = jsonRoundTrip(t, a), jsonRoundTrip(t, b)

		// What the call should do: whether it's valid, and the name, URL, and interval of the check after it
		expected := existing
		valid := true
		switch op % 4 {
		case addOutbound, changeOutbound:
			valid = validURL(a)
			expected.Name, expected.URL = a, a
		case addInbound, changeInbound:
			if name := strings.TrimSpace(a); name != "" || op%4 == addInbound {
				valid = validName(name)
				expected.Name = name
			}
			if b != "" || op%4 == addInbound {
				interval, err := time.ParseDuration(b)
				valid = valid && err == nil && interval >= time.Minute && interval <= 365*24*time.Hour && interval%time.Second == 0
				expected.Interval = interval.String()
			}
		}

		res := callToolResult(t, session, name, args)

		var after checks
		callTool(t, session, "list_checks", nil, &after)
		if !valid {
			is.True(t, res.IsError, "expected a tool error for", name, a, b)
			is.EqualSlice(t, before.Checks, after.Checks)
			is.Equal(t, commits, s4qltest.CountCommits(t, db), "commits after a tool error")
			return
		}
		if res.IsError {
			t.Fatal("tool error for", name, a, b, ":", textOf(res))
		}

		var c check
		out, err := json.Marshal(res.StructuredContent)
		is.NotError(t, err)
		is.NotError(t, json.Unmarshal(out, &c))
		is.Equal(t, expected.Name, c.Name)
		is.Equal(t, expected.URL, c.URL)
		is.Equal(t, expected.Interval, c.Interval)

		// list_checks lists the check as the tool returned it, and the others as they were
		expectedList := slices.Clone(before.Checks)
		switch op % 4 {
		case addOutbound, addInbound:
			expectedList = append(expectedList, c)
		case changeOutbound, changeInbound:
			is.Equal(t, existing.ID, c.ID)
			expectedList[slices.IndexFunc(expectedList, func(x check) bool { return x.ID == c.ID })] = c
		}
		// Checks created at the same time are listed in no particular order
		byID := func(x, y check) int { return strings.Compare(x.ID, y.ID) }
		slices.SortFunc(expectedList, byID)
		slices.SortFunc(after.Checks, byID)
		is.EqualSlice(t, expectedList, after.Checks)

		// Put things back as they were
		switch op % 4 {
		case addOutbound, addInbound:
			callTool(t, session, "remove_check", map[string]any{"id": c.ID}, &struct{}{})
		case changeOutbound:
			callTool(t, session, "change_outbound_check", map[string]any{"id": outbound.ID, "url": outbound.URL}, &outbound)
		case changeInbound:
			callTool(t, session, "change_inbound_check", map[string]any{"id": inbound.ID, "name": inbound.Name, "interval": inbound.Interval}, &inbound)
		}
	})
}

// jsonRoundTrip of a string, which replaces invalid UTF-8 like JSON does.
func jsonRoundTrip(t *testing.T, s string) string {
	t.Helper()

	b, err := json.Marshal(s)
	is.NotError(t, err)
	is.NotError(t, json.Unmarshal(b, &s))
	return s
}

// validURL is true for an absolute http or https URL without control characters, with a host name, a port
// from 1 to 65535 if any, and without user info.
func validURL(u string) bool {
	parsed, err := url.Parse(u)
	if err != nil || strings.ContainsFunc(u, unicode.IsControl) {
		return false
	}
	port := 0
	if parsed.Port() != "" {
		if port, err = strconv.Atoi(parsed.Port()); err != nil {
			return false
		}
	}
	return (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Hostname() != "" && parsed.User == nil &&
		(parsed.Port() == "" || (port >= 1 && port <= 65535))
}

// validName is true for a name without leading or trailing whitespace, which isn't empty and has no
// control characters.
func validName(name string) bool {
	return name != "" && name == strings.TrimSpace(name) && !strings.ContainsFunc(name, unicode.IsControl)
}
