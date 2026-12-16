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

## Step 2: Build the uptime monitor

**Author:** builder

### Prompt Context

**Verbatim prompt:** Do not rename the Rex session. Read your brief at /private/tmp/claude-502/s/161901125328/scratchpad/handoff-builder1/brief.md and follow it.

**Interpretation:** Build the whole app in this worktree from `/docs/spec.md` and the Goal and Verification above: module `app` with exactly the packages `cmd/app`, `http`, `model`, `service`, `servicetest`, `s4ql`, and `s4qltest`, plus the Makefile, Dockerfile, CI, and README. Commit here, but don't push. Prove every Verification bullet with a test, plant faults in the trickiest guarantees to see the tests catch them, self-review with `fabrik:code-review`, and report back.

**Inferred intent:** Markus wants a finished, deployable uptime monitor that he only needs to deploy and try by hand, so the automated tests must carry the guarantees the Goal promises, above all that no alert is lost and none is resent after a restart.

### What I did

I built the app in two commits on `worktree-uptime-monitor`: `87cf699` (the app) and `57c354b` (fixes from the self-review).

- `/model` has `Check`, `Alert`, the `up`/`down` status, `Check.Slack` (10% of the interval), random hex IDs with a prefix (`c_` for checks, `a_` for alerts), and `ErrCheckNotFound`.
- `/s4ql` holds the schema, two strict `without rowid` tables, created in one migration transaction so a restart's migration writes nothing:
  - `checks` has `id`, `kind`, `name`, `url`, `interval_seconds`, `status`, `since`, and `created`.
  - `alerts` holds alerts not yet sent: `id`, `check_id`, `check_kind`, `check_name`, `status`, and `time`. An alert row copies the check's name and kind, so the alert still goes out after the check is removed.

  `SaveTransition` updates the check's status and inserts its alert in one transaction. The insert is `on conflict (id) do nothing`, so retrying after `s4ql.ErrOutcomeUnknown` is safe. `Serving` runs `select 1`, which tells without waiting whether this instance holds the lease.
- `/s4qltest` gives each test a database under its own prefix in bucket `uptime-test`. The endpoint is `AWS_ENDPOINT_URL`, or `http://localhost:7072` (the shared CI workflow's versitygw) when that's unset. It also has `Restart` (a new instance with an empty cache), `NewSpare`, and `CountCommits`, which lists `<prefix>/commits/`.
- `/service`:
  - `Monitor` keeps the checks in memory. `Tick` delivers leftover changes and alerts first. It then checks the inbound deadlines, calls the dead man's switch, and runs every outbound check concurrently.
  - Outbound runs make 3 attempts with a 10 s timeout each. Between attempts they back off 1 s and then 2 s, with equal jitter. The whole body is read within the timeout.
  - `ReceiveInbound` restarts a check's clock and marks it up.
  - `Lettermint` sends through the official `github.com/lettermint/lettermint-go` SDK v1.1.1, which uses only the standard library. Its HTTP client is wrapped in `otelhttp`. The idempotency key is the alert ID.
  - The clock is injected through the `Clock` interface (`Now`, `Sleep`, `WithTimeout`).
- `/servicetest` has `Env`, which bundles the database, a fake clock, a fake Lettermint, a dead man's switch counter, and a prepared monitor, plus a `Restart`.
- `/http`:
  - `POST /inbound/{id}`.
  - MCP at `/mcp`, stateless streamable HTTP via `github.com/modelcontextprotocol/go-sdk` v1.9.1, with the tools `list_checks`, `add_outbound_check`, `change_outbound_check`, `add_inbound_check`, `change_inbound_check`, and `remove_check`.
  - A `ready` middleware answers 503 until the monitor is ready.
  - `otelhttp` middleware makes every request a root span and turns incoming trace context into a span link.
- `/cmd/app` uses `glue/app.Start`, loads the config from the environment, and starts the server and the monitor in one errgroup. The database closes only after both have stopped.
- Around the code: `/Makefile`, `/versitygw.sh` (trimmed from `../app`), `/Dockerfile` (with `ENV APP_NAME=uptime`), `/.dockerignore`, `/.env.example`, `/.github/workflows/ci.yml` and `cd.yml`, and `/README.md` with badges for `maragudk/uptime`. I removed `/template.go`.

Self-review with `fabrik:code-review` used a panel of Claude (fable), OpenAI gpt-6.3-astra at xhigh effort (codex), and Gemini (agy, configured default model). All three returned reviews. Its findings, and what I did about each, are under "What warrants review" below.

### Why

The central decision is how alerts survive Lettermint failures and restarts without being resent. I chose an outbox, sketched in code after this list:

1. A change is recorded in memory.
2. Its new status and its alert are saved in one transaction.
3. The alert is sent with its ID as Lettermint's `Idempotency-Key`.
4. Only after sending is the alert row deleted.

Sketched in code, with the error handling left out:

```go
db.SaveTransition(ctx, checkID, status, since, alert) // status and alert, one transaction
sender.SendAlert(ctx, alert)                          // Idempotency-Key: alert.ID
db.DeleteAlert(ctx, alert.ID)                         // only once sent
```

A crash between steps 3 and 4 resends the alert, which the Goal allows; Lettermint's idempotency key even absorbs that resend for a day. No crash point loses one. The cost is two commits per transition instead of the Verification's "one commit", because the delete is a second write. I couldn't find a correct design with a single commit: without the delete, the database can't tell a sent alert from an unsent one after a restart.

### What worked

- s4ql against versitygw v1.11.0 did everything needed:
  - Conditional writes for the lease work.
  - A no-op `update` and `create table if not exists` write nothing.
  - A spare gets `ErrNotServing`, with the message "no valid lease: not_holder".
  - A spare takes over about 5 s after the holder closes.
- A fake clock whose `Sleep` returns at once and whose `WithTimeout` fires only on `Advance` makes the retry and timeout tests deterministic and fast, without `synctest`. `synctest` doesn't fit here: real `httptest` servers and S3 are outside its bubble.
- Before the self-review, I planted five faults; each made the named tests fail:
  1. Saving a transition on every outbound run gave `outbound_test.go:80: Expected "2", but got "7"` and `outbound_test.go:156: Expected "2", but got "3"`.
  2. Dropping an alert when Lettermint fails gave `outbound_test.go:330: Expected "1", but got "0"`.
  3. Marking an alert sent only in memory gave `outbound_test.go:311: Expected "1", but got "2"`.
  4. Ignoring the persisted status on `Prepare` gave `outbound_test.go:306: Expected "down", but got "up"`.
  5. Removing the `ready` middleware gave `Expected "503", but got "415"`.
- I re-planted faults against the rewritten delivery code after the review, and each failed again:
  1. Dropping alerts on any send error gave `outbound_test.go:361: Expected "1", but got "0"`.
  2. Never deleting sent alerts gave `outbound_test.go:342: Expected "1", but got "2"` and `inbound_test.go:177`.
  3. Saving on every outbound run gave `outbound_test.go:488: Expected "2", but got "3"`.
  4. Delivering an inbound recovery with the call's cancellable context gave `inbound_test.go:83: Expected "2", but got "1"`.
- A smoke run of the built binary against versitygw worked end to end. `POST /inbound/nope` answered 404, and `add_inbound_check` over MCP returned the ID and inbound URL. On SIGTERM it logged "Stopping server", then released the lease and closed the database.

### What didn't work

- Two migration statements made two commits, so `TestNewDatabase` counted 2 instead of 1. Wrapping the migration in one transaction fixed it.
- The first alert test saw 2 Lettermint attempts per tick: once on the transition and once in an end-of-tick flush. Moving the flush to the start of `Tick` fixed it.
- I expected `otelhttp` client spans to be called `HTTP GET`. In otelhttp v0.73.0 they're called `GET`.
- `go test ./cmd/app` crashed with `SIGSEGV` in the `init` of `github.com/shoenig/go-m1cpu` v0.1.7 on this Mac (Darwin 27.2). It comes in through `glue/app` → otel-config-go → the contrib host instrumentation → gopsutil. `go get github.com/shoenig/go-m1cpu@v0.2.4` fixed it.
- `make lint` failed on errcheck for `<-prepared`, and then on staticcheck S1005 for `_ = <-prepared`. A done channel avoided both. It also flagged S1016, which converting with `removeCheckOutput(in)` fixed.
- `make fmt` fails with `goimports: command not found`, so I used `gofmt -l .` and `gofmt -w` instead.
- `docker build .` can't run on mini5. `command -v` finds none of `docker`, `podman`, `colima`, `orb`, or `nerdctl`, and `/Applications` has no container app, so I couldn't verify the Build bullet.

### What I learned

- s4ql requires `go 1.27.3`, so `go mod tidy` raises the go directive from 1.27 to 1.27.3.
- Every s4ql transaction that writes is one commit object under `<prefix>/commits/`. Counting those objects is a reliable way to assert that nothing was written.
- `PingContext` waits for the lease. To ask "do I hold it now?" without waiting, run a cheap statement and look for `ErrNotServing`.
- Lettermint's SDK wraps 400 as `ErrInvalidRequest` and 422 as `ErrValidation`. Those mark an alert that will never be accepted, as opposed to 5xx, 429, or a timeout, which are worth retrying.

### What was tricky

- The first version held the monitor's mutex across S3 commits and Lettermint sends. All three reviewers flagged it: an inbound POST or an MCP call could block behind a slow send. The fix splits the work:
  - Changes are queued in memory under `mu`.
  - One deliverer at a time saves and sends them under a separate `deliverMu`. Others use `TryLock` and leave their change to the busy deliverer or the next tick.
  - Configuration changes are serialised under `configMu`.
- A failed save used to lose the observed transition: memory said "down" but the database didn't, and nothing retried. Changes now stay queued until they're saved, and ordering is kept: nothing later is saved or sent before them.
- A late inbound call between two ticks could erase an outage: the check would never be marked down, because the call reset its clock first. `ReceiveInbound` now notices a missed deadline itself. The check goes down as of the deadline and then up as of the call, and both emails go out. An inbound check's "since" for down is now the deadline, not the tick that noticed it.
- An alert Lettermint rejects for good (400 or 422) used to sit at the head of the queue forever and block every later alert. It's now dropped with an error log and an error status on the span.

### What warrants review

Self-review panel: Claude (fable), OpenAI gpt-6.3-astra at xhigh effort (codex), and Gemini (agy, configured model). No reviewer was substituted.

These consensus issues are fixed in `57c354b`:

- `mu` was held across commits and sends (3 of 3). It's now split as described under "What was tricky".
- Inbound recovery saved with the request's context, swallowed errors, and was never retried (3 of 3). It now delivers with `context.WithoutCancel` and a 1-minute timeout, and leftovers are retried on every tick.
- Readiness latched true, and lease loss went unnoticed (2 of 3). Each tick now starts with `Serving`. On failure the monitor becomes unready, skips the dead man's switch (so BetterStack alerts), and `Start` returns the error, which stops the app; a restart waits for the lease again.
- A poison alert blocked the queue, and names weren't validated (2 of 3). Rejected alerts are now dropped. Names with control characters, URLs with credentials, and intervals over a year (which could overflow `Interval + Slack`) are refused.
- The database closed while the HTTP server was still draining (2 of 3). The server and monitor now run in an inner errgroup, and `db.Close` runs after both stop.
- Secrets in URLs could leak (2 of 3). URLs with user info are refused, and request errors drop the URL by unwrapping `*url.Error`. A secret in a query string still shows up in `uptime.check.url` and in the email subject. I left that as is: the check's URL is what identifies it, and the traces and email are Markus's own.
- Queued alerts' send spans hung under another check's root span, and a cancelled run recorded `result=down` (2–3 of 3). The first attempt to save and send a change now runs under the span that made the change. Retries run under a root span of their own, `uptime.deliver_alerts`. A cancelled run sets no result.
- An `ErrOutcomeUnknown` save could duplicate or desync (2 of 3). `SaveTransition` is idempotent now, so retrying is safe.
- Comment leaks, the targeted check (all three):
  - Mentions of the lease in `http` and `service`.
  - "since that's how it's stored" in `service/check.go`.
  - "sending" wording in `s4ql`.
  - `make`/CI in the `s4qltest` package doc.
  - "shared by the other packages" in `model`.
  - "for testing" on `Server.Handler`.
- `unsafeChars` was a single-use constant (all three); it's inlined now.

These single-reviewer issues were serious, so I checked them in the code before fixing them:

- The late-heartbeat outage loss (codex), fixed as described under "What was tricky".
- `io.LimitReader` of 1 MiB let a target pass that hangs after sending more than 1 MiB (codex). Fixed, with a test that writes 2 MiB and then hangs.
- An interval overflow (codex). Intervals are capped at a year.
- The unused `Database.log` field (agy). Removed.
- Inbound deadlines delayed by slow outbound checks (agy). Deadlines now run concurrently with the outbound checks.
- The spare test ignored the `Prepare` error (codex). It now asserts that the spare is still waiting, and that it returns `context.Canceled` once cancelled.

I left `versitygw.sh` killing a possibly stale PID (codex) alone: it was copied as is from `../app`.

A reviewer should look hardest at `/service/monitor.go`, at `deliverLocked`, `saveLocked`, and `sendLocked`, and at the `withParent` span parenting. The tests in `TestMonitor_Tick_alerts` cover them.

### Future work

- Run `docker build .` somewhere with a container runtime, or let CI's build job do it.
- Bump `github.com/shoenig/go-m1cpu` to v0.2.4 in `glue`, so other apps on new macOS don't crash in `init`.
- When the app stops because the database stopped serving, changes that were never saved are lost. Outbound checks find them again on their next run. A missed inbound deadline only shows up after another full interval, because a restart restarts the clock.
