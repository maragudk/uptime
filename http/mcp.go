package http

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"maragu.dev/errors"

	"app/model"
)

// MCP server over streamable HTTP at /mcp, with tools to list, add, change, and remove checks.
//
// It's stateless, so it keeps no sessions that a restart would lose. Each request gets a server of its
// own, which knows the base URL of inbound check URLs from the request.
func MCP(mux *http.ServeMux, log *slog.Logger, m monitor) {
	handler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		return newMCPServer(m, baseURL(r))
	}, &mcp.StreamableHTTPOptions{
		Logger:    log,
		Stateless: true,
	})

	mux.Handle("/mcp", handler)
}

// baseURL of the given request, as the client reached it.
func baseURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

// checkOutput of a check from the MCP tools.
type checkOutput struct {
	ID         string `json:"id" jsonschema:"the check's ID"`
	Kind       string `json:"kind" jsonschema:"outbound or inbound"`
	Name       string `json:"name" jsonschema:"the check's name, which is the URL for an outbound check"`
	URL        string `json:"url,omitempty" jsonschema:"the URL an outbound check calls once a minute"`
	InboundURL string `json:"inbound_url,omitempty" jsonschema:"the URL to GET or POST to for an inbound check"`
	Interval   string `json:"interval,omitempty" jsonschema:"the interval within which an inbound check expects a call, before 10% slack"`
	Status     string `json:"status" jsonschema:"up or down"`
	Since      string `json:"since" jsonschema:"when the check last changed between up and down, or was created, in RFC 3339"`
}

func newCheckOutput(c model.Check, baseURL string) checkOutput {
	o := checkOutput{
		ID:     string(c.ID),
		Kind:   string(c.Kind),
		Name:   c.Name,
		Status: string(c.Status),
		Since:  c.Since.UTC().Format(time.RFC3339),
	}
	switch c.Kind {
	case model.KindOutbound:
		o.URL = c.URL
	case model.KindInbound:
		o.InboundURL = baseURL + "/inbound/" + string(c.ID)
		o.Interval = c.Interval.String()
	}
	return o
}

type listChecksInput struct{}

type listChecksOutput struct {
	Checks []checkOutput `json:"checks"`
}

type addOutboundCheckInput struct {
	URL string `json:"url" jsonschema:"the http or https URL to call once a minute, which is up if it answers 2xx after redirects"`
}

type changeOutboundCheckInput struct {
	ID  string `json:"id" jsonschema:"the outbound check's ID"`
	URL string `json:"url" jsonschema:"the new http or https URL to call"`
}

type addInboundCheckInput struct {
	Name     string `json:"name" jsonschema:"a human-readable name"`
	Interval string `json:"interval" jsonschema:"the interval within which a call must arrive, before 10% slack, as a Go duration such as 30m or 24h, at least 1m"`
}

type changeInboundCheckInput struct {
	ID       string `json:"id" jsonschema:"the inbound check's ID"`
	Name     string `json:"name,omitempty" jsonschema:"the new name, or empty to keep it"`
	Interval string `json:"interval,omitempty" jsonschema:"the new interval as a Go duration such as 30m or 24h, or empty to keep it"`
}

type removeCheckInput struct {
	ID string `json:"id" jsonschema:"the ID of the outbound or inbound check to remove"`
}

type removeCheckOutput struct {
	ID string `json:"id" jsonschema:"the ID of the removed check"`
}

func newMCPServer(m monitor, baseURL string) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "uptime", Version: "1.0.0"}, &mcp.ServerOptions{
		Instructions: "uptime monitors outbound checks, which call a URL once a minute, and inbound checks, " +
			"which expect a GET or POST to their URL within their interval plus 10% slack. It emails when a check changes between up and down.",
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "list_checks",
		Description: "List every check, with its status (up or down) and since when.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in listChecksInput) (*mcp.CallToolResult, listChecksOutput, error) {
		out := listChecksOutput{Checks: []checkOutput{}}
		for _, c := range m.GetChecks() {
			out.Checks = append(out.Checks, newCheckOutput(c, baseURL))
		}
		return nil, out, nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "add_outbound_check",
		Description: "Add an outbound check, which calls the URL with GET once a minute. It's up while the URL answers 2xx after redirects, and down when 3 attempts in a row fail.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in addOutboundCheckInput) (*mcp.CallToolResult, checkOutput, error) {
		c, err := m.AddOutboundCheck(ctx, in.URL)
		if err != nil {
			return nil, checkOutput{}, err
		}
		return nil, newCheckOutput(c, baseURL), nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "change_outbound_check",
		Description: "Change the URL of an outbound check.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in changeOutboundCheckInput) (*mcp.CallToolResult, checkOutput, error) {
		c, err := m.ChangeOutboundCheck(ctx, model.ID(in.ID), in.URL)
		if err != nil {
			return nil, checkOutput{}, err
		}
		return nil, newCheckOutput(c, baseURL), nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "add_inbound_check",
		Description: "Add an inbound check, which is down when no GET or POST to its URL arrives within its interval plus 10% slack. Returns its ID and the URL to GET or POST to.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in addInboundCheckInput) (*mcp.CallToolResult, checkOutput, error) {
		interval, err := time.ParseDuration(in.Interval)
		if err != nil {
			return nil, checkOutput{}, errors.Wrap(err, "invalid interval")
		}
		c, err := m.AddInboundCheck(ctx, in.Name, interval)
		if err != nil {
			return nil, checkOutput{}, err
		}
		return nil, newCheckOutput(c, baseURL), nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "change_inbound_check",
		Description: "Change the name, the interval, or both, of an inbound check. Its URL stays the same.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in changeInboundCheckInput) (*mcp.CallToolResult, checkOutput, error) {
		var interval time.Duration
		if in.Interval != "" {
			var err error
			if interval, err = time.ParseDuration(in.Interval); err != nil {
				return nil, checkOutput{}, errors.Wrap(err, "invalid interval")
			}
			if interval == 0 {
				return nil, checkOutput{}, errors.New("interval must be at least a minute")
			}
		}
		c, err := m.ChangeInboundCheck(ctx, model.ID(in.ID), in.Name, interval)
		if err != nil {
			return nil, checkOutput{}, err
		}
		return nil, newCheckOutput(c, baseURL), nil
	})

	mcp.AddTool(s, &mcp.Tool{
		Name:        "remove_check",
		Description: "Remove an outbound or inbound check.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, in removeCheckInput) (*mcp.CallToolResult, removeCheckOutput, error) {
		if err := m.RemoveCheck(ctx, model.ID(in.ID)); err != nil {
			return nil, removeCheckOutput{}, err
		}
		return nil, removeCheckOutput(in), nil
	})

	return s
}
