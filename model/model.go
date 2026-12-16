// Package model holds the domain types of uptime: checks and alerts.
package model

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"
)

// ID of a check or an alert.
type ID string

// NewID with the given prefix and 128 random bits, so an inbound check's ID can't be guessed.
func NewID(prefix string) ID {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error
	return ID(prefix + hex.EncodeToString(b))
}

// Kind of a check.
type Kind string

const (
	// KindOutbound checks call a URL once a minute.
	KindOutbound Kind = "outbound"
	// KindInbound checks wait for calls to arrive within their interval.
	KindInbound Kind = "inbound"
)

// Status of a check.
type Status string

const (
	StatusUp   Status = "up"
	StatusDown Status = "down"
)

// Check is the configuration and the persisted status of an outbound or inbound check.
type Check struct {
	ID   ID
	Kind Kind

	// Name of the check. For an outbound check, it is its URL.
	Name string

	// URL called by an outbound check. Empty for an inbound check.
	URL string

	// Interval within which an inbound check expects a call, before slack. Zero for an outbound check.
	Interval time.Duration

	Status Status

	// Since is when the check last changed between up and down, or when it was created.
	Since time.Time

	Created time.Time
}

// Slack after an inbound check's interval before the check is down: 10% of the interval.
func (c Check) Slack() time.Duration {
	return c.Interval / 10
}

// Alert about a check changing between up and down, persisted until it has been sent.
type Alert struct {
	ID        ID
	CheckID   ID
	CheckKind Kind
	CheckName string
	Status    Status
	Time      time.Time
}

// ErrCheckNotFound is returned for a check that doesn't exist, or isn't of the expected kind.
var ErrCheckNotFound = errors.New("check not found")
