package main

import (
	"strings"
	"testing"

	"maragu.dev/is"
)

var requiredEnv = map[string]string{
	"AWS_ACCESS_KEY_ID":       "access",
	"AWS_ENDPOINT_URL_S3":     "https://t3.storage.dev",
	"AWS_REGION":              "auto",
	"AWS_SECRET_ACCESS_KEY":   "secretsecret",
	"DATABASE_CACHE_DIR":      "cache",
	"DEAD_MANS_SWITCH_URL":    "https://uptime.example.com/heartbeat",
	"LETTERMINT_KEY":          "lm_123",
	"RECIPIENT_EMAIL_ADDRESS": "me@example.com",
	"S3_BUCKET_NAME":          "bucket",
	"S3_PREFIX":               "uptime",
	"SENDER_EMAIL_ADDRESS":    "uptime@example.com",
}

func setEnv(t *testing.T, except string) {
	t.Helper()

	for name, value := range requiredEnv {
		if name == except {
			value = ""
		}
		t.Setenv(name, value)
	}
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_IAM", "")
	t.Setenv("S3_PATH_STYLE", "")
	t.Setenv("SERVER_ADDRESS", "")
}

// TestLoadConfig doesn't run in parallel, since it sets environment variables.
func TestLoadConfig(t *testing.T) {
	t.Run("loads the config from the environment", func(t *testing.T) {
		setEnv(t, "")
		t.Setenv("S3_PATH_STYLE", "true")
		t.Setenv("SERVER_ADDRESS", ":1234")

		c, err := loadConfig()
		is.NotError(t, err)
		is.Equal(t, config{
			accessKeyID:           "access",
			bucket:                "bucket",
			cacheDir:              "cache",
			deadMansSwitchURL:     "https://uptime.example.com/heartbeat",
			endpoint:              "https://t3.storage.dev",
			lettermintKey:         "lm_123",
			pathStyle:             true,
			prefix:                "uptime",
			recipientEmailAddress: "me@example.com",
			region:                "auto",
			secretAccessKey:       "secretsecret",
			senderEmailAddress:    "uptime@example.com",
			serverAddress:         ":1234",
		}, c)
	})

	t.Run("takes the S3 endpoint from AWS_ENDPOINT_URL_S3, not the general or IAM endpoints of Tigris-style setups", func(t *testing.T) {
		setEnv(t, "")
		t.Setenv("AWS_ENDPOINT_URL", "https://fly.storage.tigris.dev")
		t.Setenv("AWS_ENDPOINT_URL_IAM", "https://iam.storage.dev")

		c, err := loadConfig()
		is.NotError(t, err)
		is.Equal(t, "https://t3.storage.dev", c.endpoint)
	})

	t.Run("fails naming AWS_ENDPOINT_URL_S3 when only AWS_ENDPOINT_URL is set", func(t *testing.T) {
		setEnv(t, "AWS_ENDPOINT_URL_S3")
		t.Setenv("AWS_ENDPOINT_URL", "https://t3.storage.dev")

		_, err := loadConfig()
		is.True(t, err != nil, "expected an error")
		is.Equal(t, "missing required environment variables: AWS_ENDPOINT_URL_S3", err.Error())
	})

	for name := range requiredEnv {
		t.Run("fails naming "+name+" when it's missing", func(t *testing.T) {
			setEnv(t, name)

			_, err := loadConfig()
			is.True(t, err != nil, "expected an error")
			is.Equal(t, "missing required environment variables: "+name, err.Error())
		})
	}

	t.Run("fails naming every missing variable", func(t *testing.T) {
		for name := range requiredEnv {
			t.Setenv(name, "")
		}

		_, err := loadConfig()
		is.True(t, err != nil, "expected an error")
		for name := range requiredEnv {
			is.True(t, strings.Contains(err.Error(), name), err.Error())
		}
	})

	t.Run("fails when the dead man's switch URL isn't an http or https URL", func(t *testing.T) {
		setEnv(t, "")
		t.Setenv("DEAD_MANS_SWITCH_URL", "uptime.example.com/heartbeat")

		_, err := loadConfig()
		is.True(t, err != nil, "expected an error")
		is.True(t, strings.Contains(err.Error(), "DEAD_MANS_SWITCH_URL"), err.Error())
	})

	for _, name := range []string{"SENDER_EMAIL_ADDRESS", "RECIPIENT_EMAIL_ADDRESS"} {
		for _, value := range []string{"uptime", "uptime@", "@example.com", "uptime@example.com, me@example.com", "<uptime@example.com"} {
			t.Run("fails when "+name+" is "+value+", which isn't an email address", func(t *testing.T) {
				setEnv(t, "")
				t.Setenv(name, value)

				_, err := loadConfig()
				is.True(t, err != nil, "expected an error")
				is.Equal(t, name+` must be an email address, got "`+value+`"`, err.Error())
			})
		}
	}

	t.Run("accepts email addresses with a display name", func(t *testing.T) {
		setEnv(t, "")
		t.Setenv("SENDER_EMAIL_ADDRESS", "Uptime <uptime@example.com>")
		t.Setenv("RECIPIENT_EMAIL_ADDRESS", "Markus <me@example.com>")

		c, err := loadConfig()
		is.NotError(t, err)
		is.Equal(t, "Uptime <uptime@example.com>", c.senderEmailAddress)
		is.Equal(t, "Markus <me@example.com>", c.recipientEmailAddress)
	})
}

// TestStart doesn't run in parallel, since it sets environment variables.
func TestStart(t *testing.T) {
	t.Run("fails before starting anything when a required variable is missing", func(t *testing.T) {
		setEnv(t, "DEAD_MANS_SWITCH_URL")

		err := start(t.Context(), nil, nil)
		is.True(t, err != nil, "expected an error")
		is.Equal(t, "missing required environment variables: DEAD_MANS_SWITCH_URL", err.Error())
	})

	t.Run("fails before starting anything when an email address isn't one", func(t *testing.T) {
		setEnv(t, "")
		t.Setenv("RECIPIENT_EMAIL_ADDRESS", "me")

		err := start(t.Context(), nil, nil)
		is.True(t, err != nil, "expected an error")
		is.Equal(t, `RECIPIENT_EMAIL_ADDRESS must be an email address, got "me"`, err.Error())
	})
}
