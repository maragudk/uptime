# Diary: Accept GET requests for inbound calls

Inbound checks accepted only POSTs to `/inbound/{id}`. Markus wants GETs too, so callers like `curl https://...` or simple cron/heartbeat clients work. The spec's Inbound entry now says "Calls arrive as GETs or POSTs to `/inbound/{id}`". Earlier work is in `/docs/diary/2026-12-16-uptime-monitor.md`.

## Goal

A GET to `/inbound/{id}` counts as an inbound call exactly like a POST: same status codes (200 known inbound check, 404 unknown or outbound ID, 503 while not ready), same effect on the check (recovery, deadline reset), same root span (named after the route, e.g. `GET /inbound/{id}`). Other methods are still refused. HEAD follows whatever Go's mux does for a GET pattern, as long as it is tested and documented. README and handler docs say GET or POST.

## Verification

- `TestInbound`: GET to a known ID returns 200 and records a call; GET to an unknown or outbound ID returns 404; a method other than GET/POST (and HEAD, per the decision) is refused; with a planted fault (GET route removed) the GET tests fail.
- A GET recovers a down inbound check and sends one recovery email, like a POST.
- `TestInbound_spans`: one root span per GET call.
- `FuzzInbound`'s oracle updated so GETs and POSTs to the check's URL get 200 and nothing else under `/inbound/` does; seeds include GET.
- `make test` and `make lint` pass; CI green.

## Step 1: Spec change and brief

**Author:** main

### Prompt Context

**Verbatim prompt:** Make inbound accept GET requests as well.
**Interpretation:** Accept GET in addition to POST on the inbound endpoint, with the spec updated first.
**Inferred intent:** Make inbound checks easier to call from simple clients.

### What I did

Agreed the spec wording with Markus and committed it (`c227d8d`). Started this diary and briefed a builder.

### Why

The spec said POST only, so the spec had to change first.

### What worked

The change is small and contained to `/http/inbound.go`, its tests, and the README.

### What didn't work

Nothing so far.

### What I learned

Go's `ServeMux` pattern `GET /path` also matches HEAD, so HEAD comes along unless excluded.

### What was tricky

A GET makes link previews and prefetchers count as calls. Accepted by Markus, since the URL is secret.

### What warrants review

That HEAD behaviour is a deliberate, tested decision.

### Future work

None.

## Step 2: Accept GET (and HEAD) on the inbound endpoint

**Author:** builder

### Prompt Context

**Verbatim prompt:** The brief: make `/http/inbound.go` accept GET as well as POST, per the Goal; decide HEAD, test it, and document it; update the README, `TestInbound`, `TestInbound_spans`, a GET-driven recovery test, and `FuzzInbound`; plant a fault.
**Interpretation:** Register the same handler for `GET /inbound/{id}` and `POST /inbound/{id}`, and make every inbound test cover both methods.
**Inferred intent:** Let simple clients (`curl`, cron heartbeats) ping an inbound check without `-X POST`.

### What I did

- `/http/inbound.go`: the handler is now a local func registered for both `GET /inbound/{id}` and `POST /inbound/{id}`. The doc comment says HEAD counts as a call and other methods get 405.
- HEAD decision: keep it as a GET-equivalent, which is what Go's `ServeMux` does for a GET pattern. A HEAD is a reasonable ping, refusing it would take an extra route or a method check, and the risk it adds (prefetchers) already comes with GET. Its span is named `GET /inbound/{id}`, since that's the pattern it matched.
- `/http/inbound_test.go`: `TestInbound` loops over GET and POST for the 200/404 subtest and a new recovery subtest (down check, two calls, one "Up" email). A HEAD subtest checks 200, 404, and that it recovers the check. PUT, PATCH, DELETE, and OPTIONS get 405, `Allow: GET, HEAD, POST`, and leave the check down. `TestInbound_spans` loops over GET and POST and matches the span name `<method> /inbound/{id}`. `FuzzInbound`'s oracle expects 200 for GET, HEAD, or POST to the check's URL. New seeds: HEAD, GET to the outbound/unknown/trailing-slash URLs, and PUT.
- `/http/server_test.go`: a `call(t, method, url)` helper next to `post`.
- `/http/mcp.go`: the MCP tool descriptions and the `inbound_url` schema said POST, so they now say GET or POST. The brief didn't mention them, but leaving them would have contradicted the spec.
- `/README.md`: the overview line, both `curl` forms, and the HEAD/405 behaviour. It also notes that link previews count as calls.

### Why

The spec now allows GETs, and the Goal asks for identical behaviour to POST.

### What worked

The tests went red first (405 for GET/HEAD, `Allow` header was `POST`), then green after adding the route. Planted fault, removing the GET route: 7 `TestInbound` subtests, the GET `TestInbound_spans` subtest, and `FuzzInbound` seeds #2 (GET) and #3 (HEAD) fail with `Expected "200", but got "405"` or `Expected "GET, HEAD, POST", but got "POST"`. `make test` and `make lint` pass, and `go test ./http -run '^$' -fuzz FuzzInbound -fuzztime 30s` found nothing in about 750k execs.

### What didn't work

- The first `go test ./http` run failed on every test with `error creating bucket at http://localhost:7072, is the local S3 server running?`. The tests need `make test-up` and `AWS_ENDPOINT_URL=http://localhost:$(./versitygw.sh port versitygw-test)`, which `make test` sets.
- After the planted-fault run, I restored with `git checkout http/inbound.go`, which also threw away the uncommitted real change. I reapplied it and reran the tests. Next time, commit before planting a fault, or revert the one line.

### What I learned

`ServeMux` sends `Allow: GET, HEAD, POST` on a 405 once both routes exist, so HEAD shows up there too.

### What was tricky

Nothing beyond the HEAD decision.

### What warrants review

- HEAD counts as a call, and its span is named `GET /inbound/{id}`.
- The MCP description wording, "the URL to GET or POST to".

### Future work

None.
