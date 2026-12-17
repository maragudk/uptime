# uptime

[![CI](https://github.com/maragudk/uptime/actions/workflows/ci.yml/badge.svg)](https://github.com/maragudk/uptime/actions/workflows/ci.yml)
[![CD](https://github.com/maragudk/uptime/actions/workflows/cd.yml/badge.svg)](https://github.com/maragudk/uptime/actions/workflows/cd.yml)

_uptime_ is a tiny uptime monitor. It calls URLs once a minute, receives calls from things that should call it regularly, and emails through [Lettermint](https://lettermint.co) when either goes down or comes back. Its state lives in [s4ql](https://www.maragu.dev/s4ql) on S3, and its checks are managed over MCP.

Made with ✨sparkles✨ by [maragu](https://www.maragu.dev/): independent software consulting for cloud-native Go apps & AI engineering.

[Contact me at markus@maragu.dk](mailto:markus@maragu.dk) for consulting work, or perhaps an invoice to support this project?

## What it does

An outbound check calls its URL once a minute. A failed call is retried, up to 3 attempts in all, and the check goes down only when all 3 fail. An inbound check expects GETs or POSTs to `/inbound/{id}`, and goes down when none arrives within its interval plus 10% slack. Each change between up and down sends one email. If Lettermint answers 409 or fails after it may have sent it, the email can arrive twice.

uptime also calls a dead man's switch URL once a minute, such as a BetterStack heartbeat, so you hear when uptime itself stops. It stops calling the URL while any alert has waited more than 5 minutes to be sent, whatever holds the alert up, so you hear when alerts don't go out either. The wait counts from the time of the change the alert is about, also for alerts uptime finds in the database when it starts. When Lettermint refuses an alert for good, answering 400 or 422, uptime drops that alert so later alerts still go out, but counts it as waiting until uptime restarts.

One instance runs at a time. There is no web UI and no auth: uptime is meant to run only behind Tailscale.

## Configuration

uptime is configured with environment variables, all listed in `.env.example`. In development it loads `.env` from the working directory, and in a container `/run/secrets/env`. If a required variable is missing, uptime refuses to start and names every missing one.

Required:

| Variable | What it is |
| --- | --- |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The S3 credentials |
| `AWS_ENDPOINT_URL_S3` | The S3 endpoint, such as `https://t3.storage.dev` for Tigris |
| `AWS_REGION` | The S3 region, `auto` for Tigris |
| `S3_BUCKET_NAME` | The bucket that holds the database |
| `S3_PREFIX` | The database's key prefix in the bucket |
| `DATABASE_CACHE_DIR` | The directory of s4ql's on-disk cache, which can be lost |
| `LETTERMINT_KEY` | The Lettermint API key |
| `SENDER_EMAIL_ADDRESS`, `RECIPIENT_EMAIL_ADDRESS` | Who the alerts are from, and who gets them |
| `DEAD_MANS_SWITCH_URL` | The http or https URL to call once a minute |

Optional:

| Variable | Default | What it is |
| --- | --- | --- |
| `S3_PATH_STYLE` | `false` | Whether to use path-style S3 URLs |
| `SERVER_ADDRESS` | `:8080` | The address the HTTP server listens on |
| `APP_NAME` | `App` | The name in logs and the OpenTelemetry service name, which the Docker image sets to `uptime` |
| `LOG_JSON` | `true` | Whether to log as JSON |
| `LOG_LEVEL` | `info` | The lowest level to log |
| `LOG_NO_TIME` | `false` | Whether to leave the time out of log lines |

Traces are exported according to the standard OpenTelemetry exporter variables, such as `OTEL_EXPORTER_OTLP_HEADERS`, which `.env.example` sets up for Honeycomb.

Tigris-style environments also set `AWS_ENDPOINT_URL_IAM`, which uptime ignores. The app doesn't read `AWS_ENDPOINT_URL` either; only the tests do.

## Running locally

- `make test` starts versitygw, a local S3 server, in the background on a port specific to this checkout, and then runs the tests.
- `make test-down` stops versitygw and deletes its data.
- `make lint` runs the linter.
- `make cover` shows the coverage of the last test run.
- `make build-docker` builds the Docker image.

To run the app against versitygw, run `make test` once, which starts it and creates the bucket `uptime-test`. Then copy `.env.example` to `.env`, and change these:

```sh
AWS_ENDPOINT_URL_S3=http://localhost:<port>
AWS_REGION=us-east-1
S3_BUCKET_NAME=uptime-test
S3_PATH_STYLE=true
S3_PREFIX=dev
```

`./versitygw.sh port versitygw-test` prints the port, and `S3_PREFIX` can be any prefix of your own. The access key `access` and the secret `secretsecret` in `.env.example` are already versitygw's. Then start the app:

```sh
go run ./cmd/app
```

With the fake Lettermint key from `.env.example`, alerts fail to send, and are kept and retried every minute. When a call to the dead man's switch fails, uptime only logs an error, each minute. Once an alert has failed to send for more than 5 minutes, uptime stops calling the dead man's switch, and logs an error about that each minute instead.

## Managing checks over MCP

uptime serves MCP over streamable HTTP, stateless and without auth, at `/mcp`. Add it to Claude Code like this, where the host `uptime` is the machine's Tailscale name:

```sh
claude mcp add --transport http uptime http://uptime:8080/mcp
```

| Tool | Arguments |
| --- | --- |
| `list_checks` | None |
| `add_outbound_check` | `url` |
| `change_outbound_check` | `id`, `url` |
| `add_inbound_check` | `name`, `interval` |
| `change_inbound_check` | `id`, and `name`, `interval`, or both, where an empty one keeps its old value |
| `remove_check` | `id` |

An interval is a Go duration such as `30m` or `24h`, of at least `1m`.

`add_inbound_check` returns the check's ID and its full inbound URL. The URL is built from the host the MCP client used to reach uptime, so add the server with the host name that the callers will use.

## Inbound calls

```sh
curl http://uptime:8080/inbound/c_…
curl -X POST http://uptime:8080/inbound/c_…
```

The ID is the one from `add_inbound_check`. uptime answers `200 OK` for a known inbound check, `404` for any other ID, and `503` while it isn't ready, which is while it starts or while another instance holds the database. The call can be a GET or a POST, and a POST's body is ignored. A HEAD counts as a call too, like a GET. Any other method gets `405`. The ID is the only secret, so treat the URL as one. Since a GET counts, anything that fetches the URL, such as a link preview, counts as a call.
