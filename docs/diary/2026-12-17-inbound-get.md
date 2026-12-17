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
