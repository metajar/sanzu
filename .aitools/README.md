# .aitools

Small tools for working on this repo, also from several git worktrees at once. Call them by absolute path from the main checkout (`<HUB>` below).

| Tool | What it does | Usage | What it saves |
|---|---|---|---|
| `bin/setup-worktree` | Gives the current worktree its own Compose project name, host ports and Connect image tag (`SANZU_VERSION=<VERSION>-s<slot>`, read by the Makefile) by writing an untracked `./.env`; checks Docker is reachable. | `<HUB>/.aitools/bin/setup-worktree` (add `--show` to print the ports) | Stops parallel stacks colliding on ports, container names and image tags. |
| `bin/host-slot` | Runs a command only while it holds a share of this machine: `live` (a live stack under test, one at a time), `heavy` (sweeps, `-race`, whole packages, image builds; one at a time, nice 19), `timing` (a measurement; waits for both and keeps both). Waits for its turn, frees the slot when the command ends. | `<HUB>/.aitools/bin/host-slot heavy -- go test -race ./enrichers/sink/` (`--show` lists the holders, `--wait MIN` limits the wait) | Parallel sessions starving each other's live faults and measurements (load 106 on 16 cores, 2026-12-16). |
| `bin/suite` | Runs the whole suite in the current worktree: `make smoke`, every `test*` make target, then `make down`. One summary line; failures show only their last lines. | `<HUB>/.aitools/bin/suite` (`-v` for full output; `--keep-on-fail` leaves the stack up after a failure) | One command and one line instead of five commands and pages of compose output. |
