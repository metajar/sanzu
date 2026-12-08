# .aitools

Small tools the agent fleet uses while working on this repo. Call them by absolute path from the hub worktree.

| Tool | What it does | Usage | What it saves |
|---|---|---|---|
| `bin/setup-worktree` | Gives the current worktree its own Compose project name and host ports by writing an untracked `./.env`; checks Docker is reachable. | `<HUB>/.aitools/bin/setup-worktree` (add `--show` to print the ports) | Stops parallel agents colliding on ports and container names. |
| `bin/suite` | Runs the whole suite in the current worktree: `make smoke`, every `test*` make target, then `make down`. One summary line; failures show only their last lines. | `<HUB>/.aitools/bin/suite` (`-v` for full output) | One command and one line instead of five commands and pages of compose output. |
