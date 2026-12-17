# Dear Agent

## Memory

Agent memory for this project. Use the `memory` skill before adding, changing, or removing entries.

### Agents ship on their own

On 2026-12-16 Markus said agents own the code here: they may commit, push, open PRs, and merge them without asking, and decide themselves when a change needs a PR and when it can go straight to `main`. He wants the finished app, not check-ins. My interpretation: this doesn't cover `docs/spec.md`, which still changes only with his agreement on the wording.

### Bump Go dependencies only when govulncheck says so

On 2026-12-16 Markus said Go dependencies are bumped only when govulncheck (the `security.yml` workflow) flags a reachable vulnerability, as in `../app`. Dependabot alerts alone, and routine updates, are not a reason to bump.
