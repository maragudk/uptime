package main

import (
	"net/mail"
	"net/url"
	"strings"

	"maragu.dev/env"
	"maragu.dev/errors"
)

// config of the app from the environment.
type config struct {
	accessKeyID           string
	bucket                string
	cacheDir              string
	deadMansSwitchURL     string
	endpoint              string
	lettermintKey         string
	pathStyle             bool
	prefix                string
	recipientEmailAddress string
	region                string
	secretAccessKey       string
	senderEmailAddress    string
	serverAddress         string
}

// loadConfig from the environment, failing with the names of all required variables that are missing
// or empty, or with the first variable that isn't a URL or email address where it must be one.
func loadConfig() (config, error) {
	var missing []string
	required := func(name string) string {
		v := strings.TrimSpace(env.GetStringOrDefault(name, ""))
		if v == "" {
			missing = append(missing, name)
		}
		return v
	}

	c := config{
		accessKeyID:           required("AWS_ACCESS_KEY_ID"),
		bucket:                required("S3_BUCKET_NAME"),
		cacheDir:              required("DATABASE_CACHE_DIR"),
		deadMansSwitchURL:     required("DEAD_MANS_SWITCH_URL"),
		endpoint:              required("AWS_ENDPOINT_URL_S3"),
		lettermintKey:         required("LETTERMINT_KEY"),
		pathStyle:             env.GetBoolOrDefault("S3_PATH_STYLE", false),
		prefix:                required("S3_PREFIX"),
		recipientEmailAddress: required("RECIPIENT_EMAIL_ADDRESS"),
		region:                required("AWS_REGION"),
		secretAccessKey:       required("AWS_SECRET_ACCESS_KEY"),
		senderEmailAddress:    required("SENDER_EMAIL_ADDRESS"),
		serverAddress:         env.GetStringOrDefault("SERVER_ADDRESS", ":8080"),
	}

	if len(missing) > 0 {
		return config{}, errors.Newf("missing required environment variables: %v", strings.Join(missing, ", "))
	}

	if u, err := url.Parse(c.deadMansSwitchURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return config{}, errors.Newf("DEAD_MANS_SWITCH_URL must be an http or https URL, got %q", c.deadMansSwitchURL)
	}

	for _, v := range []struct{ name, value string }{
		{"SENDER_EMAIL_ADDRESS", c.senderEmailAddress},
		{"RECIPIENT_EMAIL_ADDRESS", c.recipientEmailAddress},
	} {
		if _, err := mail.ParseAddress(v.value); err != nil {
			return config{}, errors.Newf("%v must be an email address, got %q", v.name, v.value)
		}
	}

	return c, nil
}
