package model_test

import (
	"strings"
	"testing"
	"time"

	"maragu.dev/is"

	"app/model"
)

func TestNewID(t *testing.T) {
	t.Run("gives the prefix and 32 random hex characters", func(t *testing.T) {
		id := model.NewID("c_")
		is.True(t, strings.HasPrefix(string(id), "c_"), string(id))
		is.Equal(t, 34, len(id))
		is.True(t, id != model.NewID("c_"))
	})
}

func TestCheck_Slack(t *testing.T) {
	t.Run("is 10% of the interval", func(t *testing.T) {
		is.Equal(t, 6*time.Minute, model.Check{Interval: time.Hour}.Slack())
		is.Equal(t, 6*time.Second, model.Check{Interval: time.Minute}.Slack())
	})
}
