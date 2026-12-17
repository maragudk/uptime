# Dear Agent

## Memory

Agent memory for this project. Use the `memory` skill before adding, changing, or removing entries.

### Agents ship on their own

On 2026-12-16 Markus said agents own the code here: they may commit, push, open PRs, and merge them without asking, and decide themselves when a change needs a PR and when it can go straight to `main`. He wants the finished app, not check-ins. On 2026-12-17 he repeated it ("Remember, you own the code") when asked to approve a specific merge, and then explicitly allowed recording here that this standing grant replaces the git skill's rule of a per-PR "merge #N" instruction in this repo. All checks must still pass before a merge. My interpretation: this doesn't cover `docs/spec.md`, which still changes only with his agreement on the wording.

### Bump Go dependencies only when govulncheck says so

On 2026-12-16 Markus said Go dependencies are bumped only when govulncheck (the `security.yml` workflow) flags a reachable vulnerability, as in `../app`. Dependabot alerts alone, and routine updates, are not a reason to bump. On 2026-12-17 he kept Dependabot alerts and security updates turned on for the repo, and said agents may dismiss Dependabot alerts and close its PRs for Go vulnerabilities when govulncheck passes, with a comment saying govulncheck finds no reachable path.
