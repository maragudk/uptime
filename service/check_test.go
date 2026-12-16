package service_test

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"hegel.dev/go/hegel"
	"maragu.dev/is"

	"app/model"
	"app/s4qltest"
	"app/service"
	"app/servicetest"
)

func TestMonitor_checks(t *testing.T) {
	t.Parallel()

	t.Run("adds, changes, and removes checks of both kinds, which survive a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		is.Equal(t, model.KindOutbound, outbound.Kind)
		is.Equal(t, model.StatusUp, outbound.Status)

		e.Clock.Advance(time.Second)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), " Backup ", time.Hour)
		is.NotError(t, err)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, time.Hour, inbound.Interval)

		removed, err := e.Monitor.AddInboundCheck(t.Context(), "Removed", time.Hour)
		is.NotError(t, err)

		outbound, err = e.Monitor.ChangeOutboundCheck(t.Context(), outbound.ID, "https://example.org/health")
		is.NotError(t, err)
		is.Equal(t, "https://example.org/health", outbound.URL)
		is.Equal(t, "https://example.org/health", outbound.Name)

		inbound, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, "", 2*time.Hour)
		is.NotError(t, err)
		is.Equal(t, "Backup", inbound.Name)
		is.Equal(t, 2*time.Hour, inbound.Interval)

		inbound, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, "Nightly backup", 0)
		is.NotError(t, err)
		is.Equal(t, "Nightly backup", inbound.Name)
		is.Equal(t, 2*time.Hour, inbound.Interval)

		is.NotError(t, e.Monitor.RemoveCheck(t.Context(), removed.ID))

		e.Restart(t)

		checks := e.Monitor.GetChecks()
		is.Equal(t, 2, len(checks))
		is.Equal(t, outbound, checks[0])
		is.Equal(t, inbound, checks[1])
	})

	t.Run("writes nothing for a change that changes nothing", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)
		commits := s4qltest.CountCommits(t, e.DB)

		_, err = e.Monitor.ChangeOutboundCheck(t.Context(), outbound.ID, outbound.URL)
		is.NotError(t, err)
		_, err = e.Monitor.ChangeInboundCheck(t.Context(), inbound.ID, inbound.Name, inbound.Interval)
		is.NotError(t, err)

		is.Equal(t, commits, s4qltest.CountCommits(t, e.DB))
	})

	t.Run("returns ErrCheckNotFound for an unknown ID, or a check of the other kind", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)
		outbound, err := e.Monitor.AddOutboundCheck(t.Context(), "https://example.com")
		is.NotError(t, err)
		inbound, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", time.Hour)
		is.NotError(t, err)

		_, err = e.Monitor.ChangeOutboundCheck(t.Context(), inbound.ID, "https://example.org")
		is.Error(t, model.ErrCheckNotFound, err)
		_, err = e.Monitor.ChangeInboundCheck(t.Context(), outbound.ID, "Backup", time.Hour)
		is.Error(t, model.ErrCheckNotFound, err)
		is.Error(t, model.ErrCheckNotFound, e.Monitor.RemoveCheck(t.Context(), "c_nope"))
	})

	t.Run("refuses invalid URLs, names, and intervals", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		for _, u := range []string{"", "example.com", "ftp://example.com", "https://", "http://exa mple.com", "https://me:secret@example.com",
			"http://:80", "https://example.com:0", "https://example.com:65536", "https://example.com/\u0085", "https://example.com/\x80"} {
			_, err := e.Monitor.AddOutboundCheck(t.Context(), u)
			is.True(t, err != nil, "expected an error for URL "+u)
		}

		for _, name := range []string{" ", "Back\nup", "Back\x00up", "Back\u0085up", "Back\u009fup", "\x80"} {
			_, err := e.Monitor.AddInboundCheck(t.Context(), name, time.Hour)
			is.True(t, err != nil, "expected an error for name "+name)
		}

		for _, interval := range []time.Duration{0, -time.Hour, 59 * time.Second, time.Minute + time.Millisecond, 366 * 24 * time.Hour} {
			_, err := e.Monitor.AddInboundCheck(t.Context(), "Backup", interval)
			is.True(t, err != nil, "expected an error for interval "+interval.String())
		}

		is.Equal(t, 0, len(e.Monitor.GetChecks()))
	})
}

// urlParts of a URL for an outbound check, put together by [urlFromParts].
type urlParts struct {
	scheme, separator, user, host, port, path, rest string
}

// urlFromParts generator, which makes URLs near and in the valid ones.
func urlFromParts() hegel.Generator[urlParts] {
	return hegel.Composite(func(tc hegel.TestCase) urlParts {
		return urlParts{
			scheme:    hegel.Draw(tc, hegel.SampledFrom([]string{"http", "https", "HTTP", "Https", "ftp", "file", "javascript", ""})),
			separator: hegel.Draw(tc, hegel.SampledFrom([]string{"://", "://", "://", ":", ":///", "//"})),
			user:      hegel.Draw(tc, hegel.SampledFrom([]string{"", "", "", "me@", "me:secret@", ":secret@", "@"})),
			host: hegel.Draw(tc, hegel.OneOf(
				hegel.Map(hegel.Domains().MaxLength(50), func(s string) string { return s }),
				hegel.Map(hegel.IPAddresses().IPv4(), func(ip netip.Addr) string { return ip.String() }),
				hegel.SampledFrom([]string{"localhost", "[::1]", "example.com", ""}),
			)),
			port: hegel.Draw(tc, hegel.OneOf(
				hegel.Just(""),
				hegel.Map(hegel.SampledFrom([]int{0, 1, 65535, 65536}), func(p int) string { return ":" + fmt.Sprint(p) }),
				hegel.Map(hegel.Integers(0, 99999), func(p int) string { return ":" + fmt.Sprint(p) }),
			)),
			path: hegel.Draw(tc, hegel.OneOf(
				hegel.Just(""),
				// A path doesn't start with "//", which would make what follows a host.
				hegel.Map(hegel.Lists(hegel.SampledFrom([]string{"a", "B", "0", "-", ".", "_", "~", "/", "%20", "%C3%A6", "æ", "\xff", "\u0085", "\u009f", "\u00a0"})).MaxSize(10),
					func(parts []string) string { return "/" + strings.TrimLeft(strings.Join(parts, ""), "/") }),
			)),
			rest: hegel.Draw(tc, hegel.SampledFrom([]string{"", "?q=1", "#top", "?q=a&r=b#top"})),
		}
	})
}

func (p urlParts) String() string {
	return p.scheme + p.separator + p.user + p.host + p.port + p.path + p.rest
}

// valid is true if the parts make an absolute http or https URL in valid UTF-8 without control characters,
// with a host name, a port from 1 to 65535 if any, and without user info, as outbound checks need.
func (p urlParts) valid() bool {
	scheme := strings.ToLower(p.scheme)
	var port int
	if p.port != "" {
		_, _ = fmt.Sscan(p.port[1:], &port)
	}
	return (scheme == "http" || scheme == "https") && p.separator == "://" && p.user == "" && p.host != "" &&
		utf8.ValidString(p.path) && !strings.ContainsFunc(p.path, unicode.IsControl) &&
		(p.port == "" || (port >= 1 && port <= 65535))
}

// validURL is true for an absolute http or https URL in valid UTF-8 without control characters, with a
// host name, a port from 1 to 65535 if any, and without user info, as outbound checks need.
func validURL(u string) bool {
	parsed, err := url.Parse(u)
	return err == nil && utf8.ValidString(u) && !strings.ContainsFunc(u, unicode.IsControl) &&
		(parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Hostname() != "" && parsed.User == nil &&
		validPort(parsed.Port())
}

// validPort is true for no port, or one from 1 to 65535.
func validPort(port string) bool {
	if port == "" {
		return true
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535
}

// validName is true for an inbound check's name, which has more than whitespace, is valid UTF-8, and has
// no control characters once trimmed.
func validName(name string) bool {
	name = strings.TrimSpace(name)
	return name != "" && utf8.ValidString(name) && !strings.ContainsFunc(name, unicode.IsControl)
}

// validInterval is true for an inbound check's interval, which is whole seconds from a minute to a year.
func validInterval(d time.Duration) bool {
	return d >= time.Minute && d <= 365*24*time.Hour && d%time.Second == 0
}

// names generator, of any text, also with control characters and invalid UTF-8.
func names() hegel.Generator[string] {
	return hegel.OneOf(
		hegel.Text().MaxSize(30),
		hegel.Text().Alphabet(" \t\nab\x00\x7f\u0085\u00a0\u2028\u200b").MaxSize(10),
		hegel.Map(hegel.Integers(0, 0xa0), func(r int) string { return "a" + string(rune(r)) + "b" }),
		hegel.Map(hegel.Binary(0, 10), func(b []byte) string { return string(b) }),
	)
}

// intervals generator, of any duration, mostly on and near the bounds of the valid ones.
func intervals() hegel.Generator[time.Duration] {
	toDuration := func(d int64) time.Duration { return time.Duration(d) }
	year := int64(365 * 24 * time.Hour)
	return hegel.OneOf(
		hegel.SampledFrom([]time.Duration{math.MinInt64, -time.Second, 0, 59 * time.Second, time.Minute,
			time.Minute + time.Nanosecond, 61 * time.Second, time.Duration(year) - time.Second, time.Duration(year),
			time.Duration(year) + time.Nanosecond, time.Duration(year) + time.Second, math.MaxInt64}),
		hegel.Map(hegel.Integers(int64(math.MinInt64), int64(math.MaxInt64)), toDuration),
		hegel.Map(hegel.Integers(int64(59*time.Second), int64(61*time.Second)), toDuration),
		hegel.Map(hegel.Integers(year-int64(time.Second), year+int64(time.Second)), toDuration),
		hegel.Map(hegel.Integers(int64(-1000), int64(1000)), func(s int64) time.Duration { return time.Duration(s) * time.Second }),
		hegel.Map(hegel.Integers(int64(0), year/int64(time.Second)+10), func(s int64) time.Duration { return time.Duration(s) * time.Second }),
	)
}

// newMemMonitor for testing, prepared, on an in-memory database.
func newMemMonitor(t *hegel.T) *service.Monitor {
	m := service.NewMonitor(service.NewMonitorOptions{
		Clock: servicetest.NewClock(),
		DB:    newMemBackend(),
		Log:   slog.New(slog.DiscardHandler),
	})
	is.NotError(t, m.Prepare(t.Context()))
	return m
}

func TestMonitor_checkValidation(t *testing.T) {
	t.Parallel()

	t.Run("adds or changes to a URL if and only if it's an absolute http or https URL with a host name, a valid port, and without user info or control characters", func(t *testing.T) {
		t.Parallel()

		hegel.Test(t, func(ht *hegel.T) {
			p := hegel.Draw(ht, urlFromParts())
			change := hegel.Draw(ht, hegel.Booleans())
			m := newMemMonitor(ht)

			var before []model.Check
			add := m.AddOutboundCheck
			if change {
				existing, err := m.AddOutboundCheck(ht.Context(), "https://example.com")
				is.NotError(ht, err)
				before = []model.Check{existing}
				add = func(ctx context.Context, u string) (model.Check, error) {
					return m.ChangeOutboundCheck(ctx, existing.ID, u)
				}
			}

			c, err := add(ht.Context(), p.String())
			if !p.valid() {
				is.True(ht, err != nil, "expected an error for", p.String())
				is.EqualSlice(ht, before, m.GetChecks())
				return
			}
			is.NotError(ht, err)
			is.Equal(ht, p.String(), c.URL)
			is.Equal(ht, p.String(), c.Name)
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 500)))
	})

	t.Run("accepts only valid URLs, for any text", func(t *testing.T) {
		t.Parallel()

		hegel.Test(t, func(ht *hegel.T) {
			u := hegel.Draw(ht, hegel.OneOf(hegel.Text().MaxSize(100), hegel.Map(urlFromParts(), urlParts.String)))
			m := newMemMonitor(ht)

			_, err := m.AddOutboundCheck(ht.Context(), u)
			if err == nil {
				is.True(ht, validURL(u), "accepted the invalid URL", u)
				return
			}
			is.Equal(ht, 0, len(m.GetChecks()))
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 500)))
	})

	t.Run("accepts a name if and only if it's valid once trimmed, and an interval if and only if it's valid", func(t *testing.T) {
		t.Parallel()

		hegel.Test(t, func(ht *hegel.T) {
			name := hegel.Draw(ht, names())
			// Often valid, so an invalid name doesn't hide behind an invalid interval
			interval := hegel.Draw(ht, hegel.OneOf(hegel.Just(time.Hour), intervals()))
			m := newMemMonitor(ht)

			c, err := m.AddInboundCheck(ht.Context(), name, interval)
			if !validName(name) || !validInterval(interval) {
				is.True(ht, err != nil, "expected an error for", name, interval)
				is.Equal(ht, 0, len(m.GetChecks()))
				return
			}
			is.NotError(ht, err)
			is.Equal(ht, strings.TrimSpace(name), c.Name)
			is.Equal(ht, interval, c.Interval)
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 1000)))
	})

	t.Run("changes a name and an interval if and only if they're valid, keeping what's empty or zero", func(t *testing.T) {
		t.Parallel()

		hegel.Test(t, func(ht *hegel.T) {
			name := hegel.Draw(ht, names())
			// Often valid, so an invalid name doesn't hide behind an invalid interval
			interval := hegel.Draw(ht, hegel.OneOf(hegel.Just(time.Hour), intervals()))
			m := newMemMonitor(ht)
			c, err := m.AddInboundCheck(ht.Context(), "Backup", time.Hour)
			is.NotError(ht, err)

			changed, err := m.ChangeInboundCheck(ht.Context(), c.ID, name, interval)
			keepName, keepInterval := strings.TrimSpace(name) == "", interval == 0
			if (!keepName && !validName(name)) || (!keepInterval && !validInterval(interval)) {
				is.True(ht, err != nil, "expected an error for", name, interval)
				is.Equal(ht, c, m.GetChecks()[0])
				return
			}
			is.NotError(ht, err)
			expected := c
			if !keepName {
				expected.Name = strings.TrimSpace(name)
			}
			if !keepInterval {
				expected.Interval = interval
			}
			is.Equal(ht, expected, changed)
			is.Equal(ht, expected, m.GetChecks()[0])
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 500)))
	})
}

func TestMonitor_checkRoundTrip(t *testing.T) {
	t.Parallel()

	t.Run("stores accepted checks so they read back identically, also after a restart", func(t *testing.T) {
		t.Parallel()

		e := servicetest.NewEnv(t)

		hegel.Test(t, func(ht *hegel.T) {
			var c model.Check
			var err error
			if hegel.Draw(ht, hegel.Booleans()) {
				p := hegel.Draw(ht, urlFromParts())
				p.scheme = hegel.Draw(ht, hegel.SampledFrom([]string{"http", "https", "HTTPS"}))
				p.separator, p.user = "://", ""
				p.host = hegel.Draw(ht, hegel.Domains().MaxLength(50))
				p.path = strings.ToValidUTF8(p.path, "")
				p.path = strings.Map(func(r rune) rune {
					if unicode.IsControl(r) {
						return -1
					}
					return r
				}, p.path)
				if !p.valid() {
					p.port = ""
				}
				c, err = e.Monitor.AddOutboundCheck(ht.Context(), p.String())
			} else {
				name := hegel.Draw(ht, hegel.Text().ExcludeCategories([]string{"Cc", "Cs"}).MinSize(1).MaxSize(200))
				ht.Assume(strings.TrimSpace(name) != "")
				interval := time.Duration(hegel.Draw(ht, hegel.Integers(int64(60), int64(365*24*60*60)))) * time.Second
				c, err = e.Monitor.AddInboundCheck(ht.Context(), name, interval)
			}
			is.NotError(ht, err)

			checks, err := e.DB.GetChecks(ht.Context())
			is.NotError(ht, err)
			is.True(ht, slices.Contains(checks, c), "expected the database to have", c)

			e.Restart(ht.T)
			is.True(ht, slices.Contains(e.Monitor.GetChecks(), c), "expected the restarted monitor to have", c)

			is.NotError(ht, e.Monitor.RemoveCheck(ht.Context(), c.ID))
		}, hegel.WithTestCases(servicetest.PropertyCases(t, 25)))
	})
}
