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

## Step 3: Property-based and fuzz tests

**Author:** builder

### Prompt Context

**Verbatim prompt:** Do not rename the Rex session. Read your brief at /private/tmp/claude-502/s/161901125328/scratchpad/handoff-builder2/brief.md and follow it.

**Interpretation:** Add Hegel property-based tests and Go fuzz tests where they add assurance beyond the example tests: an alert state machine against a reference model, retry and deadline timing, validation and round-trips, and fuzz targets for `/inbound/{id}` and the MCP tools. Every property must be shown to fail on a planted fault. Fix real bugs test-first, keep `make test` fast, don't restructure the app, and don't push.

**Inferred intent:** Markus wants more than examples behind the spec's hardest promise, that no alert is lost and none is resent after a restart. Randomised event sequences should look for the interleavings nobody thought to write down.

### What I did

Commits on `worktree-uptime-monitor`, oldest first:

- `983e669` fixes two bugs the state machine found (details under "What worked").
- `0eec98a` adds the alert state machine.
- `01259cd` adds the timing properties.
- `2cd021a` tightens validation, with the validation and round-trip properties.
- `7411c17` adds the fuzz targets.
- `694378e` covers `ChangeOutboundCheck` in the URL property, after `hegel-skill:hegel-review`.
- `6935051` has the fixes from the self-review.

Tests added:

- **Alert state machine.** `TestMonitor_alerts` in `/service/monitor_test.go` uses `hegel.RunStateful`. Its rules add, change, and remove checks of both kinds, and set target modes (up, down, failing once or twice and then up). They tick by small and large steps, and to exactly an inbound deadline ±1ns. They receive inbound calls, also for unknown IDs, and restart the monitor on a new database instance. They set Lettermint to accept, fail, or reject one subject, and set the database mode: healthy, saves fail, deletes fail, both fail, or "outcome unknown" (the write happens but returns an error, like `s4ql.ErrOutcomeUnknown`).

  A `spyDB` wraps the database and records every first save and delete, and which alerts the monitor was told are saved. After each step the machine checks:

  - A step that changes nothing makes no commits.
  - Every email matches a saved alert's content, and each check's first deliveries are a prefix of its save order.
  - An alert reaches Lettermint again only in a later instance, and only if it wasn't deleted before.
  - Statuses match the model.
  - Saved alerts alternate and follow the model's transitions in order.
  - After a delivering step with saving working, every change of a live check is saved.
  - After a delivering step with Lettermint taking alerts, every alert the monitor knows is saved has reached it.

  At the end of each case, `settle` heals everything, ticks, and checks that every saved alert was answered and no alert rows are left. It checks that the database agrees with the monitor, and that a restart and another tick send nothing and write nothing.

  It runs twice: 100 cases on an in-memory `memBackend`, which counts a commit only for a write that changes something, and 10 cases on real s4ql against versitygw, which checks the commit counts and restarts against the real thing. `servicetest.PropertyCases` multiplies case counts by the `PBT_FACTOR` environment variable.
- **Retry timing.** `TestMonitor_Tick_outboundRetries` in `/service/outbound_test.go` draws a script of 3 attempts. Each answers with a status from 200 to 599, sends a 200 whose body is cut short, or redirects to `/ok` or `/fail`. The property checks:
  - The attempt count and the status follow from the script alone.
  - The pauses fall in [b/2, b], with the backoff b starting at 1s and doubling.
  - Every attempt and the dead man's switch call get a 10s timeout, so a run ends within the minute.
  - The pauses vary across cases, which is the jitter.
- **Inbound deadlines.** `TestMonitor_inboundDeadline` in `/service/inbound_test.go` covers every valid interval from 60s to 365 days. It computes the deadline independently, as seconds × 1100ms, and draws a time on the deadline, 1ns after it, or up to an interval late. Either a tick notices or a late call does. On the deadline the check stays up. After it, the check is down since exactly the deadline, or, for a late call, two emails go out, down with the deadline's time and then up.
- **Validation and round-trips.** In `/service/check_test.go`:
  - URLs built from parts (scheme, separator, user info, host, port, path with escapes and invalid UTF-8, query) are accepted by add and change if and only if an independent oracle on the parts says so.
  - Any text is accepted only if it's a valid URL.
  - Names (any text, control characters, invalid UTF-8, single characters from U+0000 to U+00A0) and intervals (bounds ±1ns and ±1s, any int64) are accepted on add and change if and only if valid, and empty or zero keeps the old value on change.
  - Accepted checks read back identically from s4ql and after a restart.
- **Fuzz targets.** `FuzzInbound` in `/http/inbound_test.go` turns a method, a target, and a body into a raw HTTP/1.1 request and serves it with the full handler. It expects no 5xx. A POST to the inbound check's URL gets a 200, and nothing else under `/inbound/` does. Outside `/mcp`, nothing writes or changes the checks. Seed targets use `{inbound}` and `{outbound}` placeholders, since check IDs differ in every fuzz worker process. `FuzzMCP` in `/http/mcp_test.go` calls `add_outbound_check`, `change_outbound_check`, `add_inbound_check`, or `change_inbound_check` with any strings. An independent oracle decides validity. A valid call must succeed with exactly the expected values, and `list_checks` must show it and leave the others as they were. An invalid call must be a tool error that changes nothing and writes nothing. The seeds are the `f.Add` calls, which `make test` runs.
- **Helpers.**
  - `servicetest`'s fake Lettermint keeps one ordered log of answered emails, with `Email.Rejected` and `Answered()`.
  - `servicetest.Clock` records `Timeouts()`.
  - The `servicetest` and `s4qltest` helpers take `testing.TB`, so fuzz tests can use them.
  - `s4qltest` shares one S3 client.
  - `.hegel/` is in `/.gitignore`.
  - `hegel.dev/go/hegel` v0.11.2 is in `/go.mod`.

Fuzzing, locally:

- `FuzzInbound` ran 2 minutes, about 1.58 million executions. Most never get past `http.ReadRequest`.
- `FuzzMCP` ran 5 minutes, about 35,000 executions. Every accepted call commits to S3, so it's slow.
- A 3-minute `FuzzMCP` run with a planted fault, ESC (U+001B) allowed in names, didn't find it.

None found anything. After the self-review changed both targets, I fuzzed each again for 2 minutes, `FuzzMCP` for about 15,000 executions, and found nothing. The whole service package passed with `PBT_FACTOR=10` in 91s.

### Why

The example tests in step 2 pin down the scenarios someone thought of. The state machine looks for the interleavings nobody did: a removal between a save that seemed to fail and its retry, a change recorded while another deliverer holds the lock, deletes failing while alerts queue up. That's exactly where it found bugs. Running it on both backends is a trade-off. The in-memory backend runs enough cases to find rare interleavings, and real s4ql keeps the fake honest about commits and restarts.

### What worked

The state machine and properties found these bugs, each fixed test-first:

1. **A change recorded during delivery waited for the next tick** (`983e669`). If a change was recorded while another deliverer held `deliverMu`, its own `TryLock` failed, and the holder didn't look again before unlocking. An inbound recovery could wait a minute, and was lost if the instance stopped first. `tryDeliver` now loops while changes are left. A deterministic test with a `blockingSender` failed before with `Expected "up", but got "down"`.
2. **A saved alert sat unsent until a restart** (`983e669`). When `SaveTransition` committed but returned an error, the monitor kept the change unsaved. If the check was removed before the retry, the retry got `ErrCheckNotFound` and dropped the change, though its alert row was in the database. `SaveTransition` now succeeds for an alert that's already saved, also once its check is deleted. The test failed before with `Expected "1", but got "0"`, and the s4ql test with `Expected nil error, but got check not found`.
3. **Outbound URLs without a host name, and names and URLs that aren't UTF-8** (`2cd021a`). `http://:80` passed validation (`parsed.Host` is `:80`), although it can never be called. A name of `"\x80"` passed validation, and then s4ql refused it with `s4ql: not supported: argument 3, which is text that is not valid UTF-8`. Validation now checks `Hostname()` and UTF-8. The round-trip property found the UTF-8 case and the URL property the host case.
4. **No alert went out while a save failed** (`6935051`). My own change in `983e669` made `deliverLocked` return before sending when a save failed, where the old code sent regardless. Two self-reviewers caught it. A test that fails without the fix now covers it, and so does the machine's new check that every alert the monitor knows is saved reaches Lettermint.
5. **While deletes failed, only one alert was ever sent** (`6935051`, from before this step). `sendLocked` stopped at an alert it had sent but couldn't delete, so every later alert waited until deletes worked. The machine's new check found it as soon as I added it: two inbound checks, deletes failing, a tick at the deadline. An alert that can't be deleted now stays queued without holding up the ones after it.
6. **The race had a second door** (`6935051`). In `deliverLeftovers`, the path for an empty queue unlocked without looking for changes recorded meanwhile. All three reviewers found it. It's fixed the same way as 1. I found no deterministic test for it, because the window is between two lines.

Planted faults, each run and then removed, with what caught it:

- **State machine** (in-memory unless noted):
  - Drop alerts on any send error: "alert … was saved, but never reached Lettermint".
  - Write on every outbound run: "expected no commits for a step that changes nothing, but got 2", shrunk to adding one down outbound check. On s4ql the same message came out, but shrinking took about 358s.
  - `Prepare` ignores the saved status: "expected check … to be down … but it's up".
  - `Prepare` doesn't load unsent alerts: "expected no alerts left in the database".
  - Send newest first: "saved, but never reached Lettermint".
  - Deadline without slack: "expected no commits … got 2".
  - 2 attempts instead of 3: "… got 1".
  - Remove `a.sent = true`: "reached Lettermint twice in the same instance".
  - No sends after a failed save, and a failed delete stopping sending: "is saved and Lettermint takes alerts, but it didn't reach Lettermint".
- **Retries:**
  - Backoff doesn't double: caught.
  - Jitter up to 1.5×: caught.
  - Only 200 counts as up: `Expected "1", but got "3"`.
  - Body not read: `Expected "3", but got "1"`.
  - 4 attempts: `Expected "3", but got "4"`.
  - Fixed pause without jitter: "pause 0 is always 1s".
  - Resending after a failed send in one delivery: `Expected "1", but got "3"` in the example test.
- **Deadlines:**
  - Deadline 1ns early: caught.
  - Slack of 1/9: caught.
  - Down since the tick instead of the deadline: caught.
  - A late call ignoring the missed deadline: caught.
- **Validation:**
  - Invalid UTF-8 names: shrunk to `"\x80"`.
  - Intervals not whole seconds: shrunk to `60000000001`.
  - Names not trimmed: `Expected "b", but got "b  "`.
  - User info allowed: shrunk to `http://me@localhost`.
  - Upper bound a second off: `31536001000000000`.
  - Lower bound a second off: `60000000000`.
  - No URL validation on change: shrunk to `http://`.
  - No UTF-8 check on URLs: `http://0.0.0.0/\xff`.
  - ESC allowed in names: caught in 4 of 6 runs of 1000 cases.
- **Fuzz:**
  - 500 for unknown checks: caught by seeds.
  - Every call records a change: `Expected "3", but got "5"` commits.
  - Calls to outbound checks accepted: caught.
  - Always 404: `Expected "200", but got "404"`.
  - Interval 0 keeping the old one: caught.
  - Host check on `Host`: seed `http://:80`.
  - A year rejected: seed `8760h`.

The in-memory and s4ql runs agreed throughout, and with the fix for bug 2, `memBackend.SaveTransition` mirrors s4ql. Over 1000 in-memory cases, a restart lost a change in about 24% of cases, an alert reached Lettermint again after a restart in about 10%, and an alert was rejected in about 5%, so the rare paths do get exercised.

### What didn't work

- My first `targets` fake answered 200 in "down" mode after 3 failures, and the model disagreed. Down now always answers 500.
- The oracle counted "outcome unknown" as "saving works" and demanded saved changes there. Only healthy and deletes-fail modes count now. It also demanded everything saved after any step; now only after delivering steps.
- A helper named `RuleTickAfter` broke `hegel.RunStateful`, which takes every `Rule`-prefixed method as a rule with signature `func(hegel.TestCase)`. It's `tickAfter` now.
- Rare failures with `dial tcp …: connect: can't assign requested address` came from macOS running out of ephemeral ports. The http.Transport keeps 2 idle connections per host and closes the rest, and each closed connection sits in TIME_WAIT for 30s. The fixes:
  - The servers are shared across cases, with one target server per outbound check.
  - Client connections are closed after each case.
  - `CountCommits` uses one shared S3 client.

  After that, 12 runs in a row of 1000 cases passed. The self-review asked for the same per-case cleanup in the retry and deadline properties.
- In the retry property, the transport transparently retries a GET whose connection drops before any response bytes, which overran the script and hung. Answering with a 200 whose body is cut short (`Content-Length: 100`, write, `Flush`, `panic(http.ErrAbortHandler)`) avoids that, and a real 10s context deadline bounds each case, since the fake clock never times out on its own.
- Planting faults in the retry property first made failing runs hit the 300s `go test` timeout: `FAIL app/service 300.330s`. A goroutine dump showed the test stuck on `sync.(*Mutex).Lock` at `outbound_test.go:754`. I had held the script's mutex around `hegel.Draw`, and Hegel aborts a case from inside `Draw` while shrinking, so the lock was never released. Drawing first and then locking fixed it, and every planted fault failed in under a second after that.
- The round-trip property first filtered with `ht.Assume(validURL(u))` and failed with `FailedHealthCheck: FilterTooMuch … 50 inputs were rejected … while only 5 valid inputs were generated`. It now builds valid inputs directly.
- My URL path generator could emit a lone `%`, which `url.Parse` rightly refuses, and, as codex pointed out, a path starting with `//` could turn `http:` + `//a` into a valid URL that the oracle called invalid. Paths are built from whole tokens now and never start with `//`.
- `FuzzMCP` first expected added checks at the end of `list_checks`. Checks created at the same instant come in no particular order, so it compares sorted by ID.
- Logging through `testing.F` inside a fuzz function panics (`f.Log was called inside the fuzz target`), so `newFuzzMonitor` builds a monitor with a discarding logger. Helpers take the inner `*testing.T`.

### What I learned

- In hegel's Go API, `Draw` can abort the case, so never hold a lock across it. A `Rule` prefix is reserved in state machines. `-short` cuts cases to 10. `HEGEL_STATISTICS=1` prints statistics, and failing examples are saved in `.hegel/` and replayed first.
- An oracle on the parts a string is built from is only independent if concatenation can't change the parts' meaning.
- A narrow planted fault, one specific control character, is caught only some of the time at 1000 cases. Before I added a generator of single characters and drew a valid interval half the time, so an invalid interval couldn't hide the invalid name, the property caught it in 2 of 8 runs. Fuzzing found nothing in 3 minutes, because each MCP call is slow.

### What was tricky

The delivery locking. `tryDeliver` gives up when another deliverer holds `deliverMu`, so the holder must look for new changes after every place it could finish, including the early return for an empty queue, and do so after unlocking. Several deliveries also interact. A failed save must not stop sending what's already saved, and an undeletable alert must not stop later alerts. A failed send must stop sending for the rest of that delivery, so changes recorded meanwhile don't each trigger another attempt at the same failing send. That last point is new in `6935051`.

### What warrants review

- `/service/monitor.go`: `tryDeliver`, `deliverLeftovers`, `deliverLocked`, and `sendLocked`, and their doc comments. `/s4ql/check.go`: `SaveTransition` and `alertSaved`.
- The oracle in `/service/monitor_test.go`: `checkSaved` deliberately doesn't require changes of removed checks to be saved, because the monitor drops them by design. This is in my report as a question.
- Behaviour that changed for users. Emails now go out sooner while S3 saves or deletes fail, URLs like `http://:80` and names or URLs that aren't UTF-8 get a tool error, and an alert saved with an unknown outcome is sent at once instead of after a restart.
- Test time: `make test` takes about 5s, where it took about 2.7s before this step. The service package takes 3–4s. With `PBT_FACTOR=10`, the validation and round-trip properties alone took 86s, since the round-trip runs on s4ql.
- Self-review with `fabrik:code-review`: Claude (fable), OpenAI gpt-6.3-astra at xhigh effort (codex), and Gemini (agy, configured model). All three returned reviews. Fixed in `6935051`:
  - The empty-path race (3 of 3).
  - No sends while a save fails (2 of 3).
  - Connections left open by the retry and deadline properties (3 of 3).
  - Random IDs in `FuzzInbound` seeds (2 of 3).
  - `FuzzInbound` not asserting the 200, and its no-writes check covering `/mcp` (2 of 3 each).
  - The untested UTF-8 URL check (2 of 3).
  - Jitter the retry property couldn't see (2 of 3).
  - The repeated send of a failed alert (2 of 3).
  - Dead code in `pending` (2 of 3).
  - A comment relying on the monitor's connection pooling (2 of 3).
  - From single reviewers, after checking: the URL generator's false failure, `FuzzMCP` accepting tool errors for valid input, the `SaveTransition` doc being broader than the code, `Email`'s stale doc, and the S3 client shared in `NewDatabase` too.
- Left as is:
  - `countClient`, now `sharedClient`, which all three flagged in the constants check and all three said to keep, since it must live at package level.
  - The single-reviewer points in "Future work".

### Future work

- Decide whether a change recorded for a check that's removed before it's saved should still send its email. The monitor now drops it, which the spec's "a lost alert is not [acceptable]" could be read to forbid. Codex and the adversarial reviewer both raised it.
- Shutdown doesn't save leftover changes: a change recorded while a cancelled tick holds the delivery lock is lost at shutdown (codex).
- Validation accepts ports out of range (`:0`, `:99999`) and C1 control characters in URLs, which become email subjects.
- While a check's Lettermint subject is rejected (422), and if the sender is misconfigured, every alert is dropped with only a log line.
- The fuzz targets count S3 commits on every input, which gets slower as the commit history grows during long fuzz runs.
- The alert machine checks that alerts were saved before they reached Lettermint only after each step, not at the instant of sending.

## Step 4: Refuse out-of-range ports and control characters in URLs

**Author:** builder

### Prompt Context

**Verbatim prompt:** Lead here. Q2: all four behaviour changes confirmed, keep them. Q3: yes, refuse out-of-range ports (0 and >65535) and C1 control characters in URLs (and names, if not already), with tests, planting a fault as before. Q1: I am asking Markus; do not touch that behaviour yet, I will send his answer here. Commit Q3 when done and end your turn with a short STATUS line in the report file (append, keep the rest).

**Interpretation:** Make outbound URL validation refuse ports 0 and above 65535 and C1 control characters, check that names already refuse C1, test it all, and plant faults. Leave the dropping of changes of removed checks alone.

**Inferred intent:** A URL becomes the check's name and the email subject, so it should be held to the same rules as a name, and a check that can never be called shouldn't be accepted.

### What I did

`validateURL` in `/service/check.go` now refuses any control character (`unicode.IsControl`, which covers C0, DEL, and C1) with "URL must not have control characters". It also refuses a port that isn't from 1 to 65535 with "URL port must be from 1 to 65535". Names already refused C1 characters, because `validateName` also uses `unicode.IsControl`.

I tightened the tests first and saw them fail:

- The parts oracle and `validURL` in `/service/check_test.go` and `validURL` in `/http/mcp_test.go` now require a port from 1 to 65535 and no control characters.
- The URL generator draws the ports 0, 1, 65535, and 65536 directly, and path tokens U+0085, U+009F, and U+00A0 (a non-breaking space, which is valid).
- `FuzzMCP` got seeds with ports 0, 65535, and 65536, and with U+0085.
- The example test of invalid input got these URLs and names with U+0085, U+009F, and `\x80`.

Before the fix, the properties failed with `expected an error forhttp://0.0.0.0:0`, `expected an error forHTTP://128.215.226.179:65536`, and an accepted URL with U+0085 in its path. `FuzzMCP` failed with `expected a tool error for add_outbound_check https://example.com:0`.

### Why

The lead confirmed the earlier behaviour changes and asked for these.

### What worked

Every planted fault was caught:

- Port 0 allowed: shrunk to `http://0.0.0.0:0`.
- Port 65536 allowed: shrunk to `http://0.0.0.0:65536`, and `FuzzMCP` failed on its seed.
- C1 allowed in URLs: shrunk to `http://localhost/\u0085`.
- C1 allowed in names: shrunk to `"\u0080"`.

### What didn't work

Nothing failed unexpectedly.

### What I learned

`url.Parse` refuses ASCII control characters, but not C1 characters, which are two bytes in UTF-8. It checks only that a port is numeric, not its range.

### What was tricky

The round-trip property builds valid URLs from the same parts generator, so it now strips control characters from the path and drops an invalid port before adding the check.

### What warrants review

`validateURL` in `/service/check.go`. A URL with a port like `:080` is read as 80 and accepted.

Markus decided that dropping a change of a check that's removed before the change is saved is too fringe to matter, so the drop stays, with no spec change. `RemoveCheck`'s doc comment now says so: saved alerts are still sent, but a change that isn't saved yet is dropped. The state machine already allowed the drop: removal marks the check's unsaved changes lost. Its doc comment now says that's by design, and lists the check that every saved alert reaches Lettermint, which step 3 added.

### Future work

None from this step.

## Step 5: Rejected alerts pause the dead man's switch, a bounded flush on shutdown, the S3 endpoint variable, and the README

**Author:** builder

### Prompt Context

**Verbatim prompt:** Do not rename the Rex session. Read your brief at /private/tmp/claude-502/s/161901125328/scratchpad/handoff-builder3/brief.md and follow it.

And, mid-turn, from the lead: "Lead here, one more task (4) from Markus: the app must work with this Tigris-style env: AWS_ENDPOINT_URL_S3=https://t3.storage.dev and AWS_ENDPOINT_URL_IAM=https://iam.storage.dev (IAM is unused by us, must just not break anything). Today cmd/app/config.go requires AWS_ENDPOINT_URL. Change the app to take the S3 endpoint from AWS_ENDPOINT_URL_S3 (required) instead, and drop AWS_ENDPOINT_URL from the app config, .env.example, and README. Test harness/CI may keep whatever env the shared workflow provides for versitygw, as long as it still works. Add a config test. Commit separately."

**Interpretation:** Four things, each with tests that fail without the change, and with planted faults:

1. After Lettermint rejects an alert for good, stop calling the dead man's switch until a later alert is accepted, keep dropping the rejected alert, record the rejection as an error on the alert's span, and teach `TestMonitor_alerts` the rule.
2. On shutdown, make one bounded attempt to save and send what's pending.
3. Add README sections on what uptime does, configuration, running locally, MCP, and inbound calls.
4. Read the S3 endpoint from `AWS_ENDPOINT_URL_S3` instead of `AWS_ENDPOINT_URL`, in its own commit.

**Inferred intent:** Close the last two ways an alert could vanish unnoticed: a misconfigured sender, and a shutdown that drops a queued change. Also make the app deployable on Tigris as Markus's environment is set up, and documented well enough to run.

### What I did

Commits on `worktree-uptime-monitor`, oldest first:

- `d2caa93` adds the dead man's switch pause.
- `9e4d1ed` switches the config to `AWS_ENDPOINT_URL_S3`.
- `3a025b5` adds the shutdown flush.
- `078d973` adds the README sections.
- `eea3fbe` has the fixes from the self-review, which moved the switch call back to the start of the tick.

**The pause.** `service.Monitor` has a `rejected` flag. `sendLocked` sets it when an alert is rejected (`errAlertRejected`, from Lettermint's 400 or 422) and clears it when an alert is sent. `Tick` reads the flag first, then calls the dead man's switch concurrently with everything else, as it did before this step. So a rejection counts from the next tick. While paused, the `uptime.dead_mans_switch` root span has `uptime.dead_mans_switch.paused=true` and an error status, and the monitor logs an error every minute. The flag lives in memory only, so a restart calls the dead man's switch again. The brief accepts that, and the `Monitor` doc says so.

The rejection is recorded on the alert's own span, `lettermint.send`, which carries `uptime.alert.id`. That span now gets the status "alert rejected" and `uptime.alert.rejected=true`, instead of "send failed". Before, the monitor set an error status on whatever span was in its context. That could be another check's outbound run, which delivered this alert as a side effect, so I removed it.

**The flush.** When its context is done, `Monitor.Start` calls `flush`. It gets a 5-second timeout from the injected clock, checks `Serving` like a tick does, and runs `deliverLeftovers`. Waiting for the delivery lock had to be cancellable too, since an inbound call can hold it with its own 1-minute context. So `deliverMu sync.Mutex` became `deliverLock chan struct{}` (capacity 1), with `tryLockDeliver`, `lockDeliver(ctx)`, and `unlockDeliver`. If anything is still unsaved afterwards, it logs an error.

**Config.** `/cmd/app/config.go` requires `AWS_ENDPOINT_URL_S3`. `/.env.example` uses it. New tests check that `AWS_ENDPOINT_URL` and `AWS_ENDPOINT_URL_IAM` don't affect the endpoint, and that a missing `AWS_ENDPOINT_URL_S3` is named even when `AWS_ENDPOINT_URL` is set. The test harness still reads `AWS_ENDPOINT_URL` (`/Makefile`, `/s4qltest/database.go`), which the lead allowed. s4ql gets the endpoint explicitly, so the IAM variable can't reach it.

**README.** A `fabrik:writer` sub-agent wrote the sections from a brief with facts I had checked. I fixed the `APP_NAME` row, since glue uses it as the log name and the OpenTelemetry service name, and committed it.

**Tests.**

- `/service/outbound_test.go`:
  - Example tests of the pause: rejected, then a failed send that isn't a rejection, then accepted; and a restart resuming the calls.
  - A span test of the paused dead man's switch.
  - The retry property's bound on the run's length is back to how it was.
- `/service/lettermint_test.go` is new. It covers span status and attributes for a 422 rejection, a 400 rejection, and a 500.
- `/service/monitor_test.go`:
  - Four `TestMonitor_Start` subtests of the flush: a change recorded while a cancelled tick delivers is saved and sent; nothing is sent once the database doesn't serve; and two that stop on time, one when a send hangs and one when another deliverer holds the lock.
  - In the state machine, `paused` follows the last email Lettermint answered in this instance, and a restart resets it. After every step, `checkDeadMansSwitch` expects exactly one call for a tick, unless the machine was paused before the step, and no calls for anything else. A new Lettermint mode, "reject all", is the misconfigured sender.
- `/servicetest/service.go` has `Lettermint.SetRejectingAll`.

### Why

The brief wanted a rejected alert to be noticed. The dead man's switch is already watched, so silencing it is the cheapest signal that reaches Markus. The flush closes the gap codex found in step 3. A change queued while a cancelled tick held the lock had nobody left to save it.

### What worked

- Each new test failed before its fix, for the stated reason:
  - The pause examples: `outbound_test.go:750: Expected "1", but got "3"` and `outbound_test.go:779: Expected "0", but got "1"`.
  - The span test: `Expected "alert rejected", but got "send failed"`.
  - The config tests: `Expected nil error, but got "missing required environment variables: AWS_ENDPOINT_URL"`.
  - The flush tests: `monitor_test.go:94: Expected "3", but got "0"`, `timed out waiting for the monitor to send the alert that's left`, `no timeout of 5s within 10 seconds`, and `monitor_test.go:126: Expected "1", but got "2"` for the missing `Serving` check.
- Planted faults against the final code, each caught:
  - Never pausing: the machine said "expected 0 calls of the dead man's switch, but got 1 (ticking: true, alert rejected: true)", and the examples failed.
  - Never resuming: "expected 1 calls … but got 0 (ticking: true, alert rejected: false)".
  - Pausing on transient failures: the same message, against the first version.
  - Deciding after the tick's deliveries: the same message, on s4ql, and the examples failed.
  - No flush: `Expected "3", but got "0"`, and both bound tests timed out.
  - A flush without a bound, or with an unbounded wait for the lock: the matching bound test timed out.
  - A flush with the cancelled context: `Expected "3", but got "0"`.
  - No `Serving` check in the flush: `Expected "1", but got "2"`.
  - 400 not counted as a rejection: `Expected "alert rejected", but got "send failed"`.
- The new tests passed 30 and 20 times in a row under `-race`.
- I ran the built binary against versitygw with `AWS_ENDPOINT_URL_S3` and `AWS_ENDPOINT_URL_IAM` set:
  - `POST /inbound/c_nope` answered 404.
  - `add_inbound_check` over MCP returned the inbound URL, and a POST to it answered 200.
  - On SIGTERM it logged "Stopping server", released the lease, and closed the database.
- `make test` takes about 4.5–4.8s, down from the 5.4s I measured before starting.

### What didn't work

- At first I moved the dead man's switch call to the end of the tick, so a rejection would count in the same tick, and the model could expect the pause state after the tick. Claude and codex both pointed out that the call's interval then depends on how long the checks and sends take: about 93s when a target starts hanging, and possibly over a minute with sends. That could trip a heartbeat monitor with a short grace. All three reviewers also saw that a cancelled tick then always logs a failed call. Deciding at the start of the tick fixed both, and made the model simpler: it expects the pause state from before the step.
- After that move, `TestMonitor_Start`'s "gives up … when sending an alert hangs" failed with `timed out waiting for the monitor to send the alert that's left`. My `waitForTick` helper waited for the dead man's switch call, which no longer marks the end of the tick. I replaced it with signals that can't race the tick: an attempt to send an email, or a target that holds the tick inside an outbound call until it's cancelled. The inbound check in the lock-holding test now starts out down, saved through `SaveTransition` and `DeleteAlert`, so no deadline depends on when the tick reads the clock.
- A planted fault that both moved the dead man's switch and returned early also skipped the outbound checks, so it proved nothing. I planted a clean one instead.
- My first local run left an instance running. `pkill -f <scratchpad>/uptime` matched nothing, because the process ran as `./uptime`. I found it with `lsof -ti tcp:18087 -sTCP:LISTEN` and stopped it with SIGTERM.

### What I learned

- `database/sql`'s `BeginTx` fails at once on a cancelled context, so an s4ql save with a done context reliably fails. The test of a change recorded during a cancelled tick relies on that.
- A `sync.Mutex` can't be waited on with a deadline. A channel with room for one can, and `TryLock` becomes a `select` with a `default`.
- Hegel's statistics show how rarely a rule fires. The paused path ran in only 3% of in-memory cases, because rejecting needs an exact subject. Adding "reject all" raised it to 20%. The 10 s4ql cases still rarely pause, which is fine, since they're there to keep commits honest.

### What was tricky

Deciding when the tick reads the pause flag. If it reads it after the deliveries, a rejection counts at once, but the switch's interval varies with the checks. If it reads it before, the interval stays at a minute, and a rejection counts a minute later. A minute of lag means nothing next to a heartbeat monitor's grace period, so the second is better. It also lets the model predict the call from state it already had before the step, without knowing which alerts went out in which phase of the tick.

### What warrants review

- Spec. All three reviewers said the pause contradicts `/docs/spec.md`, which says uptime calls the dead man's switch "once a minute" so Markus hears "when uptime itself stops". The brief asked for the pause, and step 2 already skipped the call when the database stops serving, but the spec doesn't mention either. My report proposes a sentence.
- Design point, raised by Claude and agy: an accepted alert clears the pause, even one for another check. A rejection that's followed within a minute or two by any accepted alert may never silence the switch for longer than a heartbeat monitor's grace. The brief specified "until a later alert is accepted", so I kept it. Pausing until a restart would be the stronger option.
- Single-reviewer findings (codex) that I checked and left as limitations, not bugs:
  - An inbound call during the flush whose change waits behind a send that uses up the 5 seconds is still lost. Before this step it was always lost.
  - An alert rejected during the final flush pauses nothing, since no tick follows and a restart resets the flag.
- Self-review panel: Claude (fable), OpenAI gpt-6.3-astra at xhigh effort (codex), and Gemini (agy, configured model). No reviewer was substituted. Fixed:
  - The interval of the switch calls (2 of 3).
  - The failed call logged on shutdown (3 of 3).
  - "Lettermint" in the monitor's `flush` comment (3 of 3).
  - The log line that called unsaved changes certainly lost (2 of 3).
  - The missing `Serving` check in the flush (codex; I confirmed that `flush` skipped it).
  - The untested 400 path (agy).
- Dropped: codex's claim that the 5-second bound doesn't cover the delivery loops. Every database call and send fails at once on a done context, so the remaining work takes microseconds. agy's note that a ready ticker and a done context race in `Start`'s `select`, which costs one extra no-op tick. Claude's points on test duplication and an overstated test comment, the latter now gone.
- Code to read: `Tick` and `flush` in `/service/monitor.go`, `callDeadMansSwitch` in `/service/outbound.go`, and `step` and `checkDeadMansSwitch` in `/service/monitor_test.go`.

### Future work

- Decide whether a rejection should pause the switch until a restart, rather than until any later accepted alert.
- Agree a spec sentence on when the dead man's switch isn't called.

## Step 6: Tie the dead man's switch to whether alerts go out

**Author:** builder

### Prompt Context

**Verbatim prompt:** Do not rename the Rex session. Read your brief at /private/tmp/claude-502/s/161901125328/scratchpad/handoff-builder4/brief.md and follow it.

**Interpretation:** Implement the spec's new dead man's switch rule. A tick skips the call while any alert has waited more than 5 minutes to be sent, whatever the cause, counting alerts found at startup too. An alert Lettermint refuses (400 or 422) is still dropped, so later alerts keep flowing, but it counts as waiting until a restart. Decide how 409 is classified. Validate both email addresses at startup. Keep the span and log signals, with the new reasons. Teach `TestMonitor_alerts` the rule, add example tests, plant a fault for each behaviour, and keep `make test` about as fast.

**Inferred intent:** The switch should mean "uptime can still reach Markus". Step 5's pause ended on any accepted alert, possibly within a minute, and covered only 400 and 422. A revoked key (401) or a long outage was retried forever while the switch said all was well.

### What I did

Commits on `worktree-uptime-monitor`:

- `4f84ad2` is the waiting rule, the sticky rejection, the email validation, and the tests.
- `3bb2b19` has the fixes from the self-review. A rejected alert now counts as waiting, so it pauses the switch once it's more than 5 minutes old, not from the next tick. The decision happens under one lock. It also has the README.

**The rule.** `Monitor.deadMansSwitchPauseReason` in `/service/monitor.go` runs at the start of `Tick`, before anything is delivered, as in step 5. It returns `"alert rejected"` if the oldest rejected alert's time is more than 5 minutes ago. It returns `"alert waited more than 5 minutes"` if any queued change (`unsaved`) or any saved alert not yet sent (`unsent` with `!sent`) has a time more than 5 minutes ago. Otherwise it returns the empty string. The comparison is strict: exactly 5 minutes still calls the switch.

An alert's wait counts from `model.Alert.Time`, the time of the change it's about. That's the creation time, except for a missed inbound deadline, where it's the deadline, at most about a tick before. I chose it over an in-memory creation time because it survives restarts, so an alert found in the database at startup is measured the same way. It also needs no new column.

**Rejections.** The `rejected atomic.Bool` is gone. `Monitor.rejected time.Time`, under `mu`, holds the time of the oldest alert dropped since the monitor was created, and a restart forgets it. `sendLocked` sets it and `a.sent` in the same critical section. `a.sent` is now written under `mu`, because the pause decision reads it from another goroutine. Only the deliverer writes it, so the deliverer still reads it without the lock.

**409.** It stays an ordinary, retried send failure, like 401, 403, 429, and 5xx. Only 400 and 422 are refusals. Our idempotency key is the alert ID, and the body depends only on the alert and the configured addresses. Lettermint's idempotency page (https://lettermint.co/docs/platform/emails/idempotency.md) lists three causes of a 409:

- a request with that key is still being processed, for example after our 10 s client timeout;
- the same key came with a different body, which only happens if `SENDER_EMAIL_ADDRESS`, `RECIPIENT_EMAIL_ADDRESS`, or the email text changed between attempts across a restart;
- an earlier attempt got a 5xx whose outcome Lettermint can't tell. Then every retry gets 409 until the key expires 24 hours after its first use.

None of these says the alert itself is invalid. Dropping the alert could lose one that never went out, and the spec forbids losing alerts but accepts duplicates. Retrying, the first case clears by itself. In the other two, the alert waits until the key expires and is then sent as new, possibly as a duplicate. Meanwhile the 5-minute rule silences the switch. The cost is under "What warrants review". The reasoning is in a comment in `/service/lettermint.go`.

**Spans and logs.** The `uptime.dead_mans_switch` span keeps `uptime.dead_mans_switch.paused`. While paused it gets `uptime.dead_mans_switch.pause_reason` and the error status `paused: <reason>`, and the monitor logs "Not calling dead man's switch" with the reason. A rejection is still recorded on the alert's `lettermint.send` span.

**Config.** `/cmd/app/config.go` checks both addresses with `net/mail.ParseAddress` after the missing-variables check, in a fixed order. A failure gives `SENDER_EMAIL_ADDRESS must be an email address, got "..."`. The raw value is kept, so a display name like `Uptime <uptime@example.com>` still reaches Lettermint.

**Fake Lettermint.** In `/servicetest/service.go`, a wrong token now gets 401 instead of 400, as the real API answers. `SetFailingWith(statusCode)` makes the fake fail with any status, and `SetFailing` now uses it.

**Tests.**

- `/service/lettermint_test.go`: 400 and 422 are rejections. 401, 403, 409, 429, and 502 are failures without `uptime.alert.rejected`, and so is a wrong key.
- `/service/outbound_test.go`, `TestMonitor_Tick_deadMansSwitch`:
  - 401 for more than 5 minutes pauses the switch, and sending the alert resumes it from the next tick.
  - 4 minutes of 500s doesn't pause it.
  - A change that can't be saved for more than 5 minutes pauses it, because of S3, not Lettermint.
  - An alert found unsent at startup, 10 minutes old, pauses the first tick even though that tick sends it.
  - A rejected alert pauses it once it's more than 5 minutes old, even after a later alert is accepted, until a restart.
- `TestMonitor_Tick_deadMansSwitchSpans` checks the reason attribute for both reasons.
- `/cmd/app/config_internal_test.go`: five bad values for each address fail, display names are accepted, and `start` fails on a bad address.
- `TestMonitor_alerts` in `/service/monitor_test.go`:
  - The model decides before each tick, in `startTick`, from state it already had: the oldest alert Lettermint rejected in this instance, and the times of the alerts the monitor holds. A held alert is either a change that's neither saved nor lost, or a saved alert that wasn't deleted and that Lettermint hasn't answered in this instance.
  - The "fail" Lettermint mode draws 401, 403, 409, 429, 500, or 503.
  - The new rule `RuleTickAtAlertAge` ticks at exactly 5 minutes after the oldest waiting or rejected alert, ±1ns.
  - A change lost to its check's removal is "held", and the model accepts either outcome while only such changes are old (more under "What was tricky").

### Why

The switch is the one signal that reaches Markus when emails don't. It now goes silent for every reason an alert can't go out, and it stays silent long enough for a heartbeat monitor to notice.

### What worked

- The new example tests failed for the stated reasons before the code changed:
  - The 401 test: `outbound_test.go:747: Expected "6", but got "8"`.
  - The S3 test: `outbound_test.go:800: Expected "6", but got "7"`.
  - The startup test: `outbound_test.go:826: Expected "1", but got "2"`.
  - The rejection test: `outbound_test.go:859: Expected "1", but got "3"`, and after the review change `outbound_test.go:860: Expected "6", but got "1"`.
  - The span tests: `outbound_test.go:946: Not true … span 1`.
  - The config tests: `config_internal_test.go:122: expected an error`.
- Planted faults, each applied with a script and reverted with `git checkout`, and each caught:
  - Unsaved changes not counted: the S3 example, and the machine's "expected no calls of the dead man's switch, since alert waited more than 5 minutes, but got 1".
  - No waiting rule at all: three examples, the span test, and the machine.
  - `>=` instead of `>`: `Expected "2", but got "1"` and others, and the machine.
  - Sent-but-undeleted alerts counted as waiting: the machine only, with "expected 1 call … but got 0". No example covers it.
  - Deciding after the tick's deliveries: three examples and the machine.
  - A later success clearing the rejection: the example and the machine. The machine took 223s, most of it shrinking.
  - A rejection that pauses at once: the example (`Expected "6", but got "1"`) and the machine.
  - Rejections never counted: the example, the span test, and the machine.
  - Keeping the newest rejected time instead of the oldest: the machine at `PBT_FACTOR=5`.
  - Alerts loaded at startup counted from startup: the startup example.
  - 409 or 401 classified as rejections: `lettermint_test.go:77: Expected "send failed", but got "alert rejected"`, and the machine.
  - No email validation: every config subtest.
- Two model-side plants justify the "held" ambiguity. Treating removed changes as never waiting fails with "expected 1 call … but got 0". Treating them as always waiting fails at 1000 cases with "expected no calls … since held, but got 1". So both outcomes really happen.
- At 1000 in-memory cases, the statistics:
  - a tick paused for a waiting alert in 47% of cases;
  - a tick called the switch while a younger alert waited in 24%;
  - a tick paused for a rejection in 21%;
  - the model couldn't tell in 4%.
- `make test` takes 4.4–5.4s, against 5.4s before. `make lint` is clean. `go test -race` with `PBT_FACTOR=10` passed on `./service` (165s) and `./cmd/app`.

### What didn't work

- My first full run of the service package hung past the 120s tool timeout. It was the old model failing against the new code and shrinking on s4ql, as step 3 saw (358s). I stopped it and updated the model first.
- My first edit script for the model died on `AssertionError` for the `RemoveCheck` block. I had copied its indentation from a `Read` display and was a tab short. Nothing was written, and I redid it with the right indentation.
- My first "no waiting rule" plant was `if false && slices.ContainsFunc(m.unsaved, …) || slices.ContainsFunc(m.unsent, …)`. Go binds `&&` tighter than `||`, so it disabled only the unsaved half. It became the "unsaved changes not counted" plant, and I planted the full one separately.
- A plant for the 409 classification used `strings.Contains` in `/service/lettermint.go`, which doesn't import `strings`: `FAIL app/service [build failed]`. I used `errors.As` with `*lettermint.APIError` instead.

### What I learned

- `lettermint-go` maps 400 to `ErrInvalidRequest`, 401 to `ErrUnauthorized`, 422 to `ErrValidation`, 429 to `ErrRateLimited`, and 5xx to `ErrServerError`, and nothing for 403 or 409. `ErrInvalidRequest` also covers its own validation before sending, which is just as permanent.
- Lettermint processes a key again as new after an error before any email was queued, such as a validation error. It blocks the key for 24 hours after a 5xx with an unknown outcome.
- A reference model can't always know the implementation's hidden state, here whether the monitor has found a removed check yet. Allowing either outcome only while that state matters, and showing with plants that both happen, beats both guessing and reaching into internals.

### What was tricky

- **Removed checks.** `RemoveCheck` drops a check's unsaved changes only when saving reaches them. Until then they count as waiting. Whether saving reaches them depends on the database mode. In "outcome unknown" mode an earlier save that returns an error stops the loop. So the model marks such changes "held" until a delivery with saving fully working, or a restart, and accepts either outcome while only held changes are old. `RemoveCheck`'s doc now says they wait until saving gets to them.
- **Reading the spec.** "An alert Lettermint refuses counts as waiting until uptime restarts." My first version paused from the tick after the rejection, which is how I had read the brief's "keeps the switch silent until the process restarts". Two reviewers from different families read the spec literally: a refused alert is a waiting alert, so it pauses the switch once it's more than 5 minutes old. The spec wins, so the second commit does that. The spec still holds, and so does the brief's "until restart": once paused, it stays paused.

### What warrants review

- **409 can hold up every later alert for up to a day.** This is the single-reviewer finding from Claude, promoted for seriousness. I checked it against `sendLocked`, which stops at the first failed alert, and against Lettermint's docs. After a 5xx with an unknown outcome, or after the sender or recipient changed across a restart, the alert at the head of the queue gets 409 on every retry until its key expires. Every later alert waits behind it. The switch goes silent after 5 minutes, so Markus hears, but a restart doesn't help, since it reloads the same alert with the same key. I kept the classification, because skipping past the alert would reorder a check's emails, and resending under a fresh key would knowingly duplicate. Both are design changes for the lead, listed under "Future work".
- **Self-review panel:** Claude (fable), OpenAI gpt-6.3-astra at xhigh (codex), and Gemini (agy, configured model). No substitutions. agy reported that `git log` failed in its sandbox and reviewed from the diff. Codex's log says it tried to rename the Rex session and the sandbox refused, so nothing changed. Fixed in `3bb2b19`:
  - A refusal paused the switch at once, against the spec's "counts as waiting" (consensus, Claude and codex).
  - `rejected` was read before `mu` and stored apart from `a.sent`, so a tick could see the alert as sent but not yet rejected, and call the switch once (consensus, codex and agy).
  - Comments in the external test package described the monitor's private retry of removed changes (consensus, codex and agy, `[comments]`). They now point at `RemoveCheck`'s doc, which describes the behaviour.
  - Single-reviewer nits I fixed because they were cheap: the `mu` comment, a 125-column doc line, and a test comment missing 5xx.
- **Dropped:**
  - The display-name address that Lettermint might refuse as a recipient. Single reviewer, minor, and unconfirmed.
  - The "until a restart" wording in a log line. A nit.
  - Codex's finding that a removed check's unsaved change keeps the switch paused while saves fail. That's the documented behaviour, and while saves fail, S3 is broken anyway. Dropping the change earlier would bring back step 3's bug 2.
  - The committed README being stale. It was already fixed in the working tree.
- **Code to read:** `deadMansSwitchPauseReason` and `sendLocked` in `/service/monitor.go`, the 409 comment in `/service/lettermint.go`, and `pauseReason`, `waiting`, `held`, and `RuleTickAtAlertAge` in `/service/monitor_test.go`.
- **README:** a `fabrik:writer` sub-agent rewrote the dead man's switch paragraph and the local-run note in `/README.md`. I changed its refusal sentence to the "counts as waiting" rule. `/.env.example` needed nothing.

### Future work

- Decide how a 409 that lasts should be handled. Options: keep it (current); skip the alert while leaving it queued, accepting reordered emails; or resend it under a new key after some time, accepting a likely duplicate. Lettermint's 409 body might tell "still processing" apart from the other cases, but I didn't check.
- No example test covers a sent-but-undeleted alert not counting as waiting. Only the machine catches that fault.
- A restart that finds an alert which was sent but never deleted, older than 5 minutes, pauses the first tick, then sends it again and resumes. That's a one-minute gap in the heartbeat, which a heartbeat monitor's grace period should absorb.

## Step 7: Don't let a stuck idempotency key block alerts

**Author:** builder

### Prompt Context

**Verbatim prompt:** Do not rename the Rex session. Read your brief at /private/tmp/claude-502/s/161901125328/scratchpad/handoff-builder5/brief.md and follow it.

**Interpretation:** Settle step 6's open question about 409, as the lead decided. When Lettermint answers 409 for an alert, send it again under a fresh idempotency key derived from the alert ID, accepting a possible duplicate, so no key ever holds up delivery. Choose the details: whether "still processing" gets a grace period first, whether the key number is persisted, and how to keep the order per check. Add focused tests, teach `TestMonitor_alerts` to generate 409s, plant a fault for each behaviour, and keep `make test` about as fast.

**Inferred intent:** Alerts should flow even when Lettermint blocks a key for a day. The dead man's switch going silent should mean "something is really wrong", not "one key got stuck".

### What I did

Commits on `worktree-uptime-monitor`:

- `952f636` is the implementation, the fake, the example tests, and the machine.
- `87b3799` gives each key its own busy minute, with a test, and drops a branch no test could reach.
- `e3f9fe3` has the fixes from the self-review (see "What warrants review").

**Lettermint's 409.** The idempotency docs (https://lettermint.co/docs/platform/emails/idempotency.md) and the sending OpenAPI spec say a 409 body looks like `{"error":{"code":"IDEMPOTENCY_CONFLICT","details":{"reason":...,"outcome_unknown":...}}}`. The enum has two reasons. `concurrent_idempotent_requests` with `outcome_unknown: false` means the key is still being processed, and a retry with the same key will succeed shortly. The same reason with `outcome_unknown: true` means an earlier request failed after its email may have been accepted, and the key is blocked until it expires 24 hours after first use. `invalid_idempotent_request` means the key came with another body. Keys are 1 to 255 bytes. `lettermint-go` v1.1.1 can't parse that body: its `apiErrorResponse` has `Error string`, but `error` is an object. It keeps the raw body in `APIError.ResponseBody`, though, so `/service/lettermint.go` parses that itself.

**Sender.** `alertSender.SendAlert` takes the idempotency key now: `SendAlert(ctx, a, idempotencyKey)`. `Lettermint.SendAlert` records the key on its span as `lettermint.idempotency_key`. A 409 goes through `idempotencyConflict`, which records `lettermint.conflict.reason` and `lettermint.conflict.outcome_unknown`. It returns `errKeyBusy` for "still processing" and `errKeyUnusable` for anything else, including a 409 without details or one whose body doesn't decode.

**Monitor.** `sendLocked` calls the new `Monitor.sendAlert`, which keeps per-alert state on `unsentAlert`. Only the deliverer touches it, so it needs no lock:

- `key` is the key number. `idempotencyKey(id, n)` is the ID for 0, and the ID with `-n` after that.
- A busy key is kept until it has been busy for a minute, measured from the first busy answer since the last other answer. Then it moves on.
- An unusable key moves on at once, unless a send under that key failed earlier in this instance, in which case the email may have gone out. Then it waits until that failure is a minute old, twice as long for each such key after that, up to an hour.
- Up to 3 keys are tried per alert per delivery. After that, the delivery stops, as for any failed send, so the order per check holds: `sendLocked` still stops at the first alert that isn't sent.

**Decisions on the brief's open points:**

- **Grace for "still processing": yes, a minute.** With a 10 s client timeout and ticks a minute apart, an in-flight request is almost always done by the next tick. Then the same key gets Lettermint's cached answer and no duplicate. The minute is measured with the clock, not by counting attempts, because deliveries also run on inbound calls and missed deadlines, which can be seconds apart. A tick that comes a hair early makes it two ticks, which is the brief's "a tick or two".
- **Persisting the key number: no.** A restart starts again from the alert's ID. With the real Lettermint, a key that already went out with the same body returns the cached 202, so walking the same deterministic sequence again is idempotent. Keys Lettermint blocked just get skipped again, up to 3 per delivery. That's why the suffix is deterministic and not random.
- **Order per check:** unchanged. A key switch happens inside one alert's send, and nothing behind it is tried until it's sent.

**Fake Lettermint** (`/servicetest/service.go`):

- It remembers every idempotency key, in first-seen order (`Keys()`).
- `SetConflicting(reason, outcomeUnknown)` answers 409 with Lettermint's body to every key it has seen before.
- `SetFailingAfterSending(true)` keeps the email, marked `Email.Failed`, and answers 500. It also blocks the key, so every later send under it gets 409 `concurrent_idempotent_requests` with `outcome_unknown: true`, even after a `Reset()`. That mirrors case (c).
- `Reset()` clears every mode but keeps the keys.
- `Emails()` includes failed-but-sent emails, since they went out.

**Tests:**

- `/service/lettermint_test.go` covers the key on the request and the span attributes for each 409 reason.
- `/service/lettermint_internal_test.go`, which is new, tables `idempotencyConflict` over each reason, a 409 without details, one that isn't JSON, a partly decodable body, and a 500.
- In `/service/outbound_test.go`, `TestMonitor_Tick_alerts` gets these example tests:
  - a new key at once for `invalid_idempotent_request`;
  - a new key for an unknown outcome after a restart, where the duplicate is allowed;
  - a busy key kept, and then sent under the same key once Lettermint is done;
  - a busy key left after exactly a minute, but not a nanosecond before;
  - a busy key that gets another answer in between gets a fresh minute;
  - each blocked key gets its own minute;
  - the backoff of 1, 2, and 4 minutes while Lettermint keeps failing after sending;
  - the later alert of a check is sent in order after a blocked key;
  - at most 3 keys per delivery while Lettermint answers 409 to everything (no churn).
- In `TestMonitor_alerts` in `/service/monitor_test.go`:
  - The Lettermint mode draws "fail after sending" and "conflict", with reason busy, outcome unknown, or invalid, next to the old modes.
  - Emails map back to alerts through `alertOfKey`.
  - A new `checkKeys` requires each alert's keys to reach Lettermint as ID, ID-1, ID-2, and so on, without skipping.
  - An alert may reach Lettermint again in the same instance only if the earlier copies were all failed-but-sent, and only before any later alert of its check reached Lettermint in this instance.
  - `checkSent` is required only while Lettermint has seen fewer than 3 keys of every unanswered alert, and while no send failed in this instance since the queue was last empty (`unsure`), because the backoff may then hold an alert legitimately.
  - `settle` ticks once, then an hour at a time, as often as the seen keys need.

At 1000 in-memory cases:

- an alert reached Lettermint under a new key in about 15% of cases;
- it went out twice in the same instance after an error in about 11%;
- a failed-but-sent email happened in about 12%.

`make test` takes about 4.9 s, about as before, and `make lint` is clean. `go test -race` with `PBT_FACTOR=10` passed on `./service` in 167 s, both before and after the review fixes.

### Why

Before this, a 409 was retried forever under the same key. In cases (b) and (c) the head alert, and every alert behind it, was stuck for up to a day, and a restart didn't help. The spec accepts a duplicate but not a lost alert. A day of silence is close enough to losing alerts that the lead decided for duplicates.

### What worked

Planted faults, each applied with a script and reverted with `git checkout`. Each was caught:

- 409 never switching keys (the old behaviour): four example tests. The machine also caught it, with "alert … is saved and Lettermint takes alerts, but it didn't reach Lettermint", after 36 s of shrinking.
- No grace for busy keys: `outbound_test.go:551: Expected "0", but got "1"`, and others.
- The grace off by one (`<=`): `Expected "1", but got "0"`.
- 4 keys per delivery instead of 3: `Expected "3", but got "4"`.
- 1 key per delivery: four examples, and the machine.
- Skipping a key number: the machine's "Lettermint saw idempotency key "…-2" of alert …, but expected key number 1 next", and examples.
- `outcome_unknown` ignored: the internal table, examples, and the machine.
- An unusable key dropping the alert as rejected (losing it): the machine's "didn't reach Lettermint", and examples.
- `a.sent = true` removed: "reached Lettermint again after it was answered in the same instance".
- `busySince` not reset on a switch: `Expected "6", but got "7"`.
- `busySince` kept across another answer: `Expected "0", but got "1"`, from the test added for it.
- No backoff: `Expected "1", but got "2"`.
- A backoff that doesn't double: `Expected "2", but got "3"`.
- `failedSince` not reset on a switch: the same.
- A partly decoded body trusted: the internal table.
- Skipping a failed alert to send the next one (reordering): the machine's "reached Lettermint again after its later alert … in the same instance", and an existing example.

Model-side plants show that each new allowance in the machine is needed:

- Forbidding every same-instance duplicate fails with "reached Lettermint twice in the same instance".
- Dropping the `fewKeys` guard fails at `PBT_FACTOR=10` with "didn't reach Lettermint".
- A settle of one tick fails with "was saved, but never reached Lettermint".

### What didn't work

- **An expectation I got wrong.** My first "each key gets its own minute" test expected 7 attempts after the third tick. By then the second key had had its minute too, so the monitor moved on to the third: `outbound_test.go:615: Expected "7", but got "8"`. The code was right, and I fixed the test.
- **Plants that missed their target.** A plant treating an unparseable 409 as busy passed, because the fake's plain 409 body `{"message":"oh no"}` is valid JSON. Its details are just empty. I then simplified the branch away. The review brought it back for partly decoded bodies, which an internal test now covers.
- **A revert that went too far.** Reverting a plant with `git checkout -q -- service/lettermint.go` also threw away an uncommitted edit of mine in that file. I redid it and committed before planting anything else.
- **A false failure in my own new order check.** After the review fixes, every plant failed the machine with "reached Lettermint again after a later alert of its check", even plants that can't change behaviour against the fake. Hegel saves failing examples in `.hegel/` and replays them first, so the unplanted code failed too. The case: deletes fail, so Down and Up are both sent but stay queued. After a restart, Lettermint fails after sending Down, and settle then sends Down under a new key, then Up. My check compared against the first-reach order across instances, where Up came before Down's same-instance copy. It now counts only later alerts that reached Lettermint in the same instance.

### What I learned

- Lettermint's 409 details are only in the idempotency page and the OpenAPI spec, not on the send page. `outcome_unknown` is a separate flag from `reason`, and it's the flag that tells "busy" from "blocked for a day".
- In a reference model, an allowance like "duplicates are fine after an error" needs a precise boundary. Otherwise it swallows real bugs, like reordering. Plants on the model side, not only on the code, show whether each allowance is both needed and tight.
- Hegel's `.hegel/` replay makes a plant run poison the next ones. Delete it after planting, or read failures with that in mind.

### What was tricky

- **The duplicate rate.** "Accept a possible duplicate" is easy to say. But a Lettermint that keeps failing after sending, which the fake models with `SetFailingAfterSending`, turned every delivery into another copy. There can be several deliveries per tick, since `missDeadline` calls `tryDeliver` for each check. The backoff only applies when a send under the key failed in this instance. So the one-off cases still switch at once: a body changed across a restart, or a key blocked by an earlier instance.
- **What the model can know.** The model can't see the monitor's per-alert timers or key position. I didn't mirror them. Instead, `checkSent` is required only where the outcome is certain (`fewKeys`, `!unsure`), and settle has to deliver everything in the end. Example tests pin down the exact timings.

### What warrants review

- **Self-review panel:** Claude (fable), OpenAI gpt-6.3-astra at xhigh (codex), and Gemini (agy, configured model). There were no substitutions. agy reported that `git log` failed in its sandbox, and reviewed from the diff. Codex said the sandbox refused a Rex session rename it attempted, so nothing changed. Fixed in `e3f9fe3`:
  - A duplicate per delivery while Lettermint fails after sending (consensus, Claude and codex; codex called it serious). I checked codex's claim of several deliveries per tick against `/service/inbound.go`, where `missDeadline` calls `tryDeliver`. Fixed with the backoff.
  - `busySince` kept across other answers, so a new in-flight request could be left at once (consensus, Claude and agy).
  - The ignored JSON decoding error, where a partly decoded body could read as busy (consensus, codex and agy).
  - Settle's fixed 10 ticks (consensus, all three).
  - `[comments]`: the test comment on `fewKeys` relied on the private 3-key limit (codex and agy). The limit is now documented on `Monitor`.
  - `[comments]`: `alertSender`'s and `Monitor`'s docs promised deduplication without the "as long as the key is remembered" limit (codex).
  - Single-reviewer points I checked and fixed because they were cheap and true: a test comment about a restart forgetting a key that was never chosen (codex), stale docs on `TestMonitor_alerts` and the fake's `Answered`/`Email` (agy), a log line announcing a send that didn't happen on the third switch (Claude), and the machine not checking the order of same-instance duplicates (codex).
- **Left as is:**
  - Rotating on a 409 whose `error.code` isn't `IDEMPOTENCY_CONFLICT` (codex, single). Lettermint's send endpoint documents only that 409. Treating an unknown 409 as unusable keeps to the decision that no 409 blocks delivery.
  - The README (Claude) is left for the lead to propose, see "Future work".
- **Code to read:**
  - `Monitor.sendAlert` and the new `Monitor` doc paragraph in `/service/monitor.go`;
  - `idempotencyConflict` in `/service/lettermint.go`;
  - `checkDeliveries`, `checkKeys`, `fewKeys`, `unsure`, and `settle` in `/service/monitor_test.go`.
- **Behaviour change for Markus:** after a 409, an alert can arrive twice, and while Lettermint fails after sending, a few times over hours: at 0, 1, 3, 7, 15, 31, and 63 minutes, then hourly. That only lasts until the alert is accepted, and the dead man's switch pauses after 5 minutes of waiting anyway.

### Future work

- The README says "Each change between up and down sends one email". A sentence that an alert can arrive twice after Lettermint answers 409 or fails after sending might belong there, if the lead wants to propose it.
- The machine doesn't model the busy grace or the backoff timing. Example tests cover them.
- A restart forgets the backoff, so a restart loop during a Lettermint incident that fails after sending would send a copy per restart. The dead man's switch goes silent long before that matters.
