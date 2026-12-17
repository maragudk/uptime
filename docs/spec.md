# Spec

This document holds only what Markus and maragubot have explicitly agreed to write here. Nothing is added or changed without that agreement. Keep it concise.

## Purpose

- **uptime makes outbound HTTP calls and receives inbound HTTP calls, and emails Markus when either goes down or comes back.** It is a minimal replacement for a hosted uptime service. Nothing is configurable unless it has to be.

## Outbound

- **Every outbound URL is called once a minute.** A call is up when it ends in a 2xx response, after following redirects. A failed call is retried with exponential backoff and jitter, up to 3 attempts in all, and the URL is down only when all 3 fail.

## Inbound

- **Each inbound check has a secret URL and an interval.** Calls arrive as GETs or POSTs to `/inbound/{id}`, where the ID is random and generated when the check is created. The check is down when no call has arrived within its interval plus slack, which is 10% of the interval.

## Alerts

- **Each change between up and down sends one email through Lettermint.** A restart never resends an alert that was already sent. A duplicate email around a crash is acceptable, but a lost alert is not.
- **uptime calls a dead man's switch URL once a minute.** An external monitor watches for those calls, so Markus hears when uptime itself stops. uptime refuses to start without the URL. It also stops calling it while it doesn't hold the database, or while an alert has waited more than 5 minutes to be sent. An alert Lettermint refuses counts as waiting until uptime restarts.

## Storage

- **All state and check configuration live in s4ql on S3.** The database is written only when a check changes between up and down, or when its configuration changes, never on a call that changes nothing. One instance runs at a time. Beyond the database on S3, it keeps only in-memory state and an on-disk cache, and it can lose both.

## Interface

- **Checks are managed over MCP.** The MCP server is served over HTTP. Its tools list every check with its status, and add, change, and remove outbound and inbound checks. Adding an inbound check returns its URL. There is no web UI and no auth. uptime runs only behind Tailscale.

## Operations

- **Everything that isn't a check comes from environment variables.** That covers S3 access, the Lettermint key, the sender and recipient addresses, and the dead man's switch URL. uptime refuses to start if a required one is missing.
- **uptime emits OpenTelemetry traces only.** Each outbound call and each inbound call or missed deadline is one root span.
