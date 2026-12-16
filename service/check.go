package service

import (
	"context"
	"net/url"
	"strings"
	"time"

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
	if name == "" {
		return model.Check{}, errors.New("name is empty")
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

// RemoveCheck with the given ID, of either kind. Its unsent alerts are still sent.
// Returns [model.ErrCheckNotFound] if there is no check with the ID.
func (m *Monitor) RemoveCheck(ctx context.Context, id model.ID) error {
	if !m.Ready() {
		return errNotReady
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.checks[id]; !ok {
		return model.ErrCheckNotFound
	}

	if err := m.db.DeleteCheck(ctx, id); err != nil {
		return err
	}

	delete(m.checks, id)
	return nil
}

func (m *Monitor) addCheck(ctx context.Context, c model.Check) (model.Check, error) {
	if !m.Ready() {
		return model.Check{}, errNotReady
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.db.CreateCheck(ctx, c); err != nil {
		return model.Check{}, err
	}

	m.checks[c.ID] = &checkState{Check: c, lastCall: c.Created}
	return c, nil
}

// changeCheck of the given kind with the given change, if it changes anything.
func (m *Monitor) changeCheck(ctx context.Context, id model.ID, kind model.Kind, change func(c *model.Check)) (model.Check, error) {
	if !m.Ready() {
		return model.Check{}, errNotReady
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	st, ok := m.checks[id]
	if !ok || st.Kind != kind {
		return model.Check{}, model.ErrCheckNotFound
	}

	c := st.Check
	change(&c)
	if c == st.Check {
		return c, nil
	}

	if err := m.db.UpdateCheck(ctx, c); err != nil {
		return model.Check{}, err
	}

	st.Check = c
	return c, nil
}

// validateURL of an outbound check, which must be an absolute http or https URL.
func validateURL(u string) error {
	parsed, err := url.Parse(u)
	if err != nil {
		return errors.Wrap(err, "invalid URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("URL scheme must be http or https")
	}
	if parsed.Host == "" {
		return errors.New("URL has no host")
	}
	return nil
}

// validateInterval of an inbound check, which must be at least a minute, since inbound deadlines are
// checked once a minute, and whole seconds, since that's how it's stored.
func validateInterval(interval time.Duration) error {
	if interval < time.Minute {
		return errors.New("interval must be at least a minute")
	}
	if interval%time.Second != 0 {
		return errors.New("interval must be whole seconds")
	}
	return nil
}
