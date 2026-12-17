package service

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"maragu.dev/errors"

	"app/model"
)

// AddOutboundCheck for the given URL, which starts out up, and is first called on the next tick.
func (m *Monitor) AddOutboundCheck(ctx context.Context, u string) (model.Check, error) {
	if err := validateURL(u); err != nil {
		return model.Check{}, err
	}

	now := m.clock.Now()
	return m.addCheck(ctx, model.Check{
		ID:      model.NewID("c_"),
		Kind:    model.KindOutbound,
		Name:    u,
		URL:     u,
		Status:  model.StatusUp,
		Since:   now,
		Created: now,
	})
}

// ChangeOutboundCheck with the given ID to call the given URL. Its status stays as it is until the next
// tick has called the new URL.
// Returns [model.ErrCheckNotFound] if there is no outbound check with the ID.
func (m *Monitor) ChangeOutboundCheck(ctx context.Context, id model.ID, u string) (model.Check, error) {
	if err := validateURL(u); err != nil {
		return model.Check{}, err
	}

	return m.changeCheck(ctx, id, model.KindOutbound, func(c *model.Check) {
		c.Name = u
		c.URL = u
	})
}

// AddInboundCheck with the given name and interval, which starts out up, with its clock starting now.
// The interval is at least a minute, and whole seconds.
func (m *Monitor) AddInboundCheck(ctx context.Context, name string, interval time.Duration) (model.Check, error) {
	name = strings.TrimSpace(name)
	if err := validateName(name); err != nil {
		return model.Check{}, err
	}
	if err := validateInterval(interval); err != nil {
		return model.Check{}, err
	}

	now := m.clock.Now()
	return m.addCheck(ctx, model.Check{
		ID:       model.NewID("c_"),
		Kind:     model.KindInbound,
		Name:     name,
		Interval: interval,
		Status:   model.StatusUp,
		Since:    now,
		Created:  now,
	})
}

// ChangeInboundCheck with the given ID to have the given name and interval. An empty name or a zero
// interval leaves that as it is. Its clock keeps running from the last call.
// Returns [model.ErrCheckNotFound] if there is no inbound check with the ID.
func (m *Monitor) ChangeInboundCheck(ctx context.Context, id model.ID, name string, interval time.Duration) (model.Check, error) {
	name = strings.TrimSpace(name)
	if name != "" {
		if err := validateName(name); err != nil {
			return model.Check{}, err
		}
	}
	if interval != 0 {
		if err := validateInterval(interval); err != nil {
			return model.Check{}, err
		}
	}

	return m.changeCheck(ctx, id, model.KindInbound, func(c *model.Check) {
		if name != "" {
			c.Name = name
		}
		if interval != 0 {
			c.Interval = interval
		}
	})
}

// RemoveCheck with the given ID, of either kind. Its saved alerts are still sent, but a change of it that
// isn't saved yet is dropped once saving gets to it, and waits to be sent until then, see [Monitor].
// Returns [model.ErrCheckNotFound] if there is no check with the ID.
func (m *Monitor) RemoveCheck(ctx context.Context, id model.ID) error {
	if !m.Ready() {
		return errNotReady
	}

	m.configMu.Lock()
	defer m.configMu.Unlock()

	m.mu.Lock()
	_, ok := m.checks[id]
	m.mu.Unlock()
	if !ok {
		return model.ErrCheckNotFound
	}

	if err := m.db.DeleteCheck(ctx, id); err != nil {
		return err
	}

	m.mu.Lock()
	delete(m.checks, id)
	m.mu.Unlock()
	return nil
}

func (m *Monitor) addCheck(ctx context.Context, c model.Check) (model.Check, error) {
	if !m.Ready() {
		return model.Check{}, errNotReady
	}

	m.configMu.Lock()
	defer m.configMu.Unlock()

	if err := m.db.CreateCheck(ctx, c); err != nil {
		return model.Check{}, err
	}

	m.mu.Lock()
	m.checks[c.ID] = &checkState{Check: c, lastCall: m.clock.Now()}
	m.mu.Unlock()
	return c, nil
}

// changeCheck of the given kind with the given change of its configuration, if it changes anything.
func (m *Monitor) changeCheck(ctx context.Context, id model.ID, kind model.Kind, change func(c *model.Check)) (model.Check, error) {
	if !m.Ready() {
		return model.Check{}, errNotReady
	}

	m.configMu.Lock()
	defer m.configMu.Unlock()

	m.mu.Lock()
	st, ok := m.checks[id]
	var c model.Check
	if ok {
		c = st.Check
	}
	m.mu.Unlock()
	if !ok || c.Kind != kind {
		return model.Check{}, model.ErrCheckNotFound
	}

	changed := c
	change(&changed)
	if changed == c {
		return c, nil
	}

	if err := m.db.UpdateCheck(ctx, changed); err != nil {
		return model.Check{}, err
	}

	// Only the configuration changes, since the status may have changed meanwhile.
	m.mu.Lock()
	defer m.mu.Unlock()
	st.Name = changed.Name
	st.URL = changed.URL
	st.Interval = changed.Interval
	return st.Check, nil
}

// validateURL of an outbound check, which must be an absolute http or https URL in valid UTF-8, without
// control characters or user info, with a host name, and with a port from 1 to 65535 if it has one.
func validateURL(u string) error {
	if !utf8.ValidString(u) {
		return errors.New("URL must be valid UTF-8")
	}
	if strings.ContainsFunc(u, unicode.IsControl) {
		return errors.New("URL must not have control characters")
	}
	parsed, err := url.Parse(u)
	if err != nil {
		return errors.Wrap(err, "invalid URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("URL scheme must be http or https")
	}
	if parsed.Hostname() == "" {
		return errors.New("URL has no host")
	}
	if parsed.User != nil {
		return errors.New("URL must not have a user name or password")
	}
	if port := parsed.Port(); port != "" {
		if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
			return errors.New("URL port must be from 1 to 65535")
		}
	}
	return nil
}

// validateName of an inbound check, which is not empty, is valid UTF-8, and has no control characters.
func validateName(name string) error {
	if name == "" {
		return errors.New("name is empty")
	}
	if !utf8.ValidString(name) {
		return errors.New("name must be valid UTF-8")
	}
	if strings.ContainsFunc(name, unicode.IsControl) {
		return errors.New("name must not have control characters")
	}
	return nil
}

// validateInterval of an inbound check, which must be whole seconds from a minute, since inbound
// deadlines are checked once a minute, to a year.
func validateInterval(interval time.Duration) error {
	if interval < time.Minute {
		return errors.New("interval must be at least a minute")
	}
	if interval > 365*24*time.Hour {
		return errors.New("interval must be at most a year")
	}
	if interval%time.Second != 0 {
		return errors.New("interval must be whole seconds")
	}
	return nil
}
