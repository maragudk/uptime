# Diary: Build the uptime monitor

Replace Markus's hosted BetterStack setup with a tiny Go service that makes outbound HTTP calls, receives inbound HTTP calls, and emails him through Lettermint when either goes down or comes back. State lives in s4ql (maragu.dev/s4ql) on S3. The agreed rules are in `/docs/spec.md`, which wins over anything here.

## Goal

A single Go service, module `app`, laid out like Markus's `../app` repo with only these packages: `cmd/app`, `http`, `model`, `service`, `servicetest`, `s4ql`, `s4qltest`. It is built and run with a Dockerfile, Makefile, and CI copied from `../app` and trimmed. go directive 1.27, cgo on.

1. **Storage.** All state and check configuration live in s4ql on S3. One instance runs at a time; until it holds s4ql's lease it answers HTTP with 503. Beyond S3 it keeps only in-memory state and the s4ql on-disk cache. The database is written only when a check changes between up and down, or when check configuration changes -- never on a call that changes nothing.
2. **Outbound checks.** Every outbound URL is GET-called once a minute, following redirects, 10 s timeout per attempt. 2xx final response is up. Failures are retried with exponential backoff and jitter, 3 attempts in all, finishing within the minute; down only when all 3 fail. One failed check (all 3 attempts) is enough to go down.
3. **Inbound checks.** Each has a random, quasi-secret ID (generated at creation), a human-readable name, and a configurable interval. Callers POST to `/inbound/{id}`. Down when no call arrived within interval + slack, slack = 10% of interval (no minimum). Last-arrival time is in memory only, so the clock restarts when the instance starts (and at creation).
4. **Alerts.** Each up/down transition of any check sends one email through Lettermint. Persisted alert state means a restart never resends an alert already sent. A duplicate around a crash is acceptable; a lost alert is not.
5. **Dead man's switch.** Once a minute, GET a dead man's switch URL (e.g. a BetterStack heartbeat). Required; startup fails without it.
6. **MCP.** MCP over streamable HTTP (official Go MCP SDK), served from the `http` package. Tools: list all checks with status (up/down and since when); add, change, remove outbound checks (URL); add, change, remove inbound checks (name, interval) -- adding returns the ID and full URL. No auth (Tailscale only), no web UI.
7. **Environment.** Configured only via env vars; startup fails on a missing required one: S3 bucket/prefix/endpoint/region/credentials and s4ql cache dir; Lettermint API key, sender address, recipient address; dead man's switch URL. Listen address optional, default `:8080`.
8. **Telemetry.** OTel traces only, to Honeycomb. `cmd/app` uses `maragu.dev/glue/app.Start` for process, logging, and OTel wiring (it is lightweight: otelconfig, errgroup, env, errors, glue/log). One root span per outbound check run (attributes: check ID, name, URL, attempts, final status code, result, state changed), with HTTP attempts as child spans via `otelhttp.NewTransport`; one root span per inbound call (check ID, name, state changed); one root span per inbound missed-deadline transition. Email sends are child spans. s4ql's `TracerProvider` option gets the global provider so lease renewals and commits show up too.

Out of scope: standby instances and automatic failover, quorum, DNS management, web UI or status page, history and graphs, channels other than email, auth, keyword or TLS-expiry checks, per-check ping intervals, configurable slack/retries/timeouts.

## Verification

All automated via `make test` and `make lint`, with no network beyond localhost and no real-time waits measured in minutes:

- **Harness.** s4ql runs against a local S3-compatible server with conditional writes, started like `../app`'s `versitygw.sh` (or whatever s4ql's own tests use, if versitygw's CAS is insufficient). `s4qltest` gives an isolated database per test. `httptest` servers stand in for targets, Lettermint, and the dead man's switch. The check loop is driven by an injectable clock/tick.
- **Outbound.** 200 target: no email and no new S3 commit objects across many ticks. 500 target: exactly 3 attempts, one down email, one commit; further failing ticks send nothing. Fails-twice-then-200: stays up, no email, no commit. Down target recovering: exactly one recovery email. Hang past timeout counts as failed; redirect to 200 is up.
- **Inbound.** POST to a known ID returns success; unknown ID returns 404. No call within interval + 10%: one down email. A later POST: one recovery email. A restart restarts the clock (no immediate false alarm).
- **Alerts.** Lettermint failing: the alert is retried and not lost, and not marked sent until it is. Restarting a new service instance on the same database with a check already down sends no new email.
- **No writes on no-op.** Count commit objects under the prefix before and after ticks/calls that change nothing; they must be equal.
- **Dead man's switch.** Fake URL receives one GET per tick. Startup fails without the env var.
- **MCP.** Using the Go MCP SDK client against the real handler: list, add, change, remove for both kinds; adding inbound returns ID and URL; changes are persisted across a restart.
- **Standby.** A second instance on the same database, while the first holds the lease, answers HTTP with 503.
- **Environment.** Startup fails with a clear error for each missing required var.
- **Spans.** Using `maragu.dev/glue/oteltest`: exactly one root span with the agreed attributes per outbound run, inbound call, and inbound missed deadline. These tests don't run in parallel.
- **Build.** `docker build .` succeeds.
- **Manual (Markus).** Deploy against Tigris with real Lettermint, add an outbound check for a URL you then break, and an inbound check you stop calling; receive down and recovery emails; stop uptime and see BetterStack alert.

## Step 1: Define the task

**Author:** main

### Prompt Context

**Verbatim prompt:** I'd like to build a tiny Go server, no Docker or anything, that does these simple things to replace my simple BetterStack monitoring setup (they have waaaay too many features, and pricing to match):
- Send pings to URLs once a minute
- Accept heartbeats over HTTP from other processes at regular configurable intervals + some slack
- Store state in S3 that has CAS, e.g. Tigris

/fabrik:define-task

**Interpretation:** Interview Markus, agree on a goal and verification, then a spec, before building anything.

**Inferred intent:** A cheap, minimal, self-hosted uptime monitor that behaves like his other apps and dogfoods s4ql.

### What I did

Interviewed Markus one question at a time, researched s4ql (`/Users/maragubot/Developer/s4ql`) and the OTel wiring in `../app` and `../glue` with sub-agents, agreed the goal point by point, and wrote `/docs/spec.md` with him entry by entry. Committed the conversation export to `/docs/conversations/2026-12-16-uptime-monitor.txt`.

### Why

The design moved a lot during the interview; pinning it down before building avoids a builder guessing.

### What worked

Researching s4ql before committing to a design: it surfaced that s4ql has a single lease holder (reads and writes), which killed the multi-instance quorum design early.

### What didn't work

The first design (two instances, quorum agreement) was incompatible with s4ql's single-lease model. Then a hot-standby design; Markus dropped that too in favour of one instance plus an external dead man's switch. Also "no Docker" reversed to "Docker, like ../app" for consistency. A sub-agent claimed `maragu.dev/glue/app` drags in the whole scaffold; reading its imports showed it doesn't.

### What I learned

- s4ql: experimental, `database/sql` driver, own SQL engine (strict subset of SQLite: no aggregates, no `OR`, no multi-row insert, no joins yet; tables must be `strict, without rowid` with a primary key). One lease holder; others get `ErrNotServing`. Lease ~30 s, renewed every 20 s. Commit = commit object + manifest CAS. No compaction yet, so the log grows; hence the write-only-on-transition rule. Needs cgo and Go 1.27.
- `maragu.dev/glue/oteltest` is standalone (OTel packages only) and gives `NewSpanRecorder(t)`, `HasAttribute`, `HasAttributeKey`.

### What was tricky

Writes-only-on-transition interacts with inbound checks: the last-arrival time is in memory, so a restart resets every inbound clock. Accepted.

### What warrants review

That the spec, goal, and verification above agree with each other.

### Future work

None beyond the build itself.
