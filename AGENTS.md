# atropos-go

Go SDK that each service embeds with `atropos.Serve` for fault injection, OpenTelemetry and the cache-box (record egress responses, replay them fail-closed when the service is frozen). The same core runs out of process as the `atroposd` sidecar (`cmd/atroposd`), with the `atropos-agent` node DaemonSet (`cmd/atropos-agent`) doing resource and netem faults. Every instance pulls its desired state from manteion.

## Workspace

<!-- Shared by the AGENTS.md of all five faults-lab repos; keep the copies in sync. Last verified 2026-11-18. -->
Five sibling git repos are checked out side by side in one workspace folder, written `faults-lab/` below (the folder itself is not a repo):

- `atropos-go`: Go SDK embedded in each service (faults, cache-box record/replay, OTel), plus the `atroposd` sidecar and the `atropos-agent` node agent.
- `manteion-go`: control plane in Go with Postgres. Holds rules and experiments and runs experiment phases.
- `zeus-go`: load generator. Runs k6 workflows and vegeta attacks when manteion asks.
- `service-beds`: the measured system, a Go port of Google's Online Boutique with atropos embedded.
- `manteion-ui`: React operator console for manteion.

zeus sends load to the bed. Each bed service embeds atropos, and every atropos instance long-polls manteion for its desired state; manteion never pushes rules. manteion calls zeus to start and stop load, and dials instance addresses only to read status and cache-box fidelity. The UI calls manteion's API (and, today, Prometheus directly).

Default checkouts lag by months. Before reading code, run `git worktree list` and `git branch -a --sort=-committerdate` and work in the newest tree. On 2026-11-16 those were: atropos-go `feat/atroposd` in `atropos-go/.claude/worktrees/elated-shannon-771fa0`; manteion-go and service-beds `feat/atropos-daemon` in `worktrees/manteion-atropos-daemon` and `worktrees/service-beds-atropos-daemon`; zeus-go `develop` in its main checkout; manteion-ui `mock-mode` in `manteion-ui/.claude/worktrees/mock-mode`. None of them was merged yet.

The lab is a single-node k3s on a home-LAN box at `10.0.0.250`. Since 2026-11-18 the lab runs there in namespace `faults-lab`: manteion with Postgres, zeus, the lean Go bed (service-beds overlay `demo`), Prometheus and an OTel collector agent, deployed only with service-beds' `scripts/lab-up.sh`. zeus runs in the cluster, not on the owner's Mac; Tempo, Loki and Grafana are not deployed. ssh works as a normal user (`<user>@10.0.0.250`, key auth) with no sudo, and kubectl works for that user. The box also runs the owner's unrelated services; leave everything outside `faults-lab` alone. The UCSC VMs (vm1, vm2, `2262-cse115b-0*.be.ucsc.edu`) are retired, so docs, manifests and scripts that name them describe history. The box is unreachable off that LAN: run `nc -z -G 5 10.0.0.250 22` before any deploy step, and check on the host what is actually deployed.

The cross-repo knowledge base is `faults-lab/docs` (not under git). `research/` is still valid background. `ONBOARDING-TLDR.md`, `STATUS-2026-08-19.md`, `design/DESIGN-CALLS-cachebox-2026-07-30.md` and the generated `api/` pages predate the pull-based desired-state protocol and the new host; read them as history.

Remotes: `github` (github.com/microfaults, public) is the primary remote; `origin` (git.ucsc.edu) is legacy.

## Commands

These mirror `.github/workflows/checks.yml` and the `Makefile`.

```bash
gofmt -l .                      # CI fails if this prints anything
go vet ./...
go build ./...                  # also: make build
go test -count=1 ./...          # also: make test
go test -race -count=1 ./...    # CI's race job
bash scripts/test-release-scripts.sh   # the release scripts' own tests, part of CI's verify job
```

- CI is GitHub Actions on Blacksmith runners. `.github/workflows/checks.yml` holds the jobs and is called by the other workflows: `verify`, `race`, `openapi`, `downstream`, `image` (a matrix that builds the sidecar, init and agent Dockerfiles and pushes nothing, skipped for pull requests from forks) and `images` (one result for the three builds, the name a branch rule requires). `ci.yml` runs them on arm64 for every pull request and every push to `develop`, so the checks show up as `arm64 / verify` and so on. `ci-x64.yml` runs them on x64 only for a pull request labelled `ci:x64` or when started by hand.
- Releases: every push to `main` runs `release.yml`, which runs the checks, pushes `atroposd`, `atropos-init` and `atropos-agent` (linux/amd64) to `ghcr.io/microfaults/atropos-go/<name>`, then creates the tag and the GitHub release. The version is the latest plain `vX.Y.Z` tag bumped by the merged pull request's label: none bumps the minor, `release:major` the major, `release:patch` the patch, `release:skip` releases nothing. `scripts/check-module-major.sh` stops a v2 or later release while the module path has no `/vN` suffix. The tag is what Go consumers require and the module proxy never forgets one, so a bad release is fixed by a new patch version, never by moving a tag.
- A pull request into `main` also runs `release-preview.yml`: it prints the version the merge will release and fails until `CHANGELOG.md` has a `## vX.Y.Z` section for it. Rename `## Unreleased` in that pull request; `release.yml` uses the section as the release notes.
- The module targets Go 1.27 (`go 1.27.3` in `go.mod`); CI installs the version `go.mod` names and the Dockerfiles use `golang:1.27` images. A consumer that re-pins this tree needs Go 1.27.3 or newer.
- OpenAPI: `make openapi` regenerates `docs/swagger.{yaml,json}`; `make openapi-check` regenerates and fails on a diff against the index. It needs `swag` v2.0.0-rc6 built with Go 1.27 (`go install github.com/swaggo/swag/v2/cmd/swag@v2.0.0-rc6`) and python3 with PyYAML. A swag binary built with an older Go cannot parse the Go 1.27 standard library.
- The CI job `downstream` checks out manteion-go `feat/atropos-daemon` (repository variable `MANTEION_REF` overrides the branch) and runs `go build` and `go vet` against this tree, after pointing manteion's `go.mod` at this checkout with a `replace`. While manteion still imports the old `git.ucsc.edu` path the job rewrites that path first; delete that rewrite from `checks.yml` once manteion has moved. It does not run manteion's tests: those are pinned to an atropos commit of manteion's own choosing (`ATROPOS_REF` in manteion's workflow), and `internal/faultcatalog` fails against this tree until manteion's catalog covers `network/packet_loss`.

## Where the code misleads

- The module path is `github.com/microfaults/atropos-go`. It was `git.ucsc.edu/microfaults/atropos-go` until December 2026, and the tags up to `v0.1.3` declare that old path, so no consumer can require them under the new one: the first usable version is the first release cut after the rename. manteion-go and service-beds still import the old path until each of them moves. The three OTel scope names follow the module path (`.../atropos-go`, `.../atropos-go/fault`, `.../atropos-go/decision`) and changed with it.
- A change here reaches nothing until each consumer re-pins it. manteion builds locally against `worktrees/atropos-pin` (through its untracked `go.work`) and in Docker against `worktrees/atropos-go`, a symlink to `worktrees/atropos-beds-pin`; its CI checks out the atropos commit named by `ATROPOS_REF` in its workflow (`df0886e`, the `atropos-pin` commit). The bed services build from their own vendored copy, which on 2026-11-16 matched `atropos-pin`, while the sidecar and agent images came from `atropos-beds-pin`. Three different atropos versions are in play at once.
- `types.go` aliases `internal/wire`, and manteion imports those types and `faultparams` directly. A wire change breaks manteion's build; a `faultparams` change changes which faults manteion's catalog accepts, depending on which pin manteion was built from.
- `network/packet_loss` and `latency` with `mechanism: netem` only run on an `atroposd` sidecar whose node agent advertises `netem`. manteion's capability filter drops the `netem` capability and filters by category only, so it sends these rules to every network-capable instance. The older vendored SDK in the beds fails to decode them; newer in-process hosts report them as unsupported.
- Reporting a rule as `unsupported` or under `errors` fails nothing. manteion's convergence barrier only checks the observed generation (and replay-set state on frozen services), so a phase whose fault no instance can run still converges and is recorded as a fault phase.
- `/admin/rules` and `/admin/fault` are short-lived overrides while an instance is connected. The next desired-state `200` replaces pushed rules (at most one 30 s long-poll hold later), and the fault watchdog drops an unconfirmed admin slot after about 90 s with default settings. A manual test against a connected instance therefore seems not to stick. manteion never calls these write endpoints; its client is read-only.
- A `409 phase_not_recording` answer to a cache-ingest batch is terminal: the SDK drops the batch without retrying. Records flushed after a recording phase stops running (for example when an operator pauses it) are lost.
- The SDK reads at most 1 MiB of a desired-state body (`io.LimitReader(resp.Body, 1<<20)` in `internal/instrument/manteion_client.go`). manteion has no matching cap, so an oversized rule set would fail to decode on every poll.
- `Config.Version` wins over `MANTEION_SERVICE_VERSION`. The bed services hard-code `Version: "0.1.0"`, so the env var their manifests set is ignored.
- The protocol contract `docs/plans/2026-10-30-desired-state-protocol.md` is wrong in two places: §4 says the kill switch writes a killed flag (manteion has none; it disables the service's rules and cancels its fault configs), and §5 says the bed vendors the SDK and upgrades together with it (not true today, see above).
- The README's "Current State" table says "shipped on `main`"; it describes this unmerged `feat/atroposd` branch.
- Metric names (`atropos_cachebox_hits_total`, `atropos_cachebox_misses_total`, `http_server_*`, ...) are what the Grafana dashboards in `service-beds/observability/` query. Renaming one breaks a dashboard silently.
- Everything in `docs/plans/` except the protocol contract is an executed plan, kept as history.

## Conventions

- Commits use conventional-commit subjects with a scope, for example `feat(netem): ...` or `fix(agent): ...`. Make one commit per request and stage files by name, not with `git add -A`.
- The owner manages branches and merges. Do not push or open pull or merge requests unless asked; when asked to push, use `github`, not `origin`.
- `docs/` describes current reality only. Brainstorming specs and implementation plans go under `docs/superpowers/`, which is gitignored here and stays local; when work ships, update the knowledge-base doc instead of committing the plan.
- Handler changes need regenerated `docs/swagger.{yaml,json}` in the same commit; see `docs/openapi-conventions.md`.

## Read these

- `README.md`: embedding, the admin endpoints (Quick Start §4) and atroposd (§8).
- `docs/plans/2026-10-30-desired-state-protocol.md`: the SDK-manteion contract, with the two errors noted above.
- `deploy/sidecar/README.md` and `deploy/agent/README.md`: sidecar and node-agent deployment, including the k3s netem checks.
