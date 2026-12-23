# Contributing to Tollgate

Thanks for helping. This guide covers the development workflow; the full SDLC (branching,
reviews, CI gates, releases) is described in [docs/SDLC.md](docs/SDLC.md), and the change
workflow is drawn in [docs/WORKFLOWS.md](docs/WORKFLOWS.md#change-and-release). Everyone taking
part is expected to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Prerequisites

- Go **1.27+** (`go.mod` is the source of truth)
- `golangci-lint` v2 for `make lint`
- Optional: Docker, for the image and the demo stack
- Optional: a C toolchain, for `go test -race` (CI always runs it)

## Workflow

1. Open or pick an issue, and agree on the approach for anything non-trivial. Changes to
   architecture get an ADR in [`docs/adr/`](docs/adr/).
2. Branch from `main`: `feat/<topic>`, `fix/<topic>`, `docs/<topic>`, `chore/<topic>`.
3. Make the change **with tests**. Each behaviour needs a test, including its failure paths.
4. Run the local gate:
   ```sh
   make lint test        # always
   make race fuzz bench  # when touching concurrency, parsing/redaction, or hot paths
   ```
5. Commit using [Conventional Commits](https://www.conventionalcommits.org/)
   (`feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `perf:`, `chore:`, `ci:`).
6. Open a pull request using the template. CI must be green, and one code-owner approval is
   required.

## Engineering rules

- **Bounded everything.** Every queue, map and buffer that client input can grow must have a
  hard cap, a metric, and a test showing the cap holds.
- **No silent drops.** Every place data can be dropped increments a counter with a reason.
- **Redaction first.** Nothing may read span data before the redactor runs (except admission:
  auth, size, decode, rate limit).
- **No secrets in config files, logs or metrics.** Secrets come from `*_env` and `*_file`
  references. Metric labels never come from span content.
- **Context everywhere.** Blocking calls take a `context.Context`, and goroutines have an
  owner that waits for them. `goleak` runs in the end-to-end tests.
- Performance claims need a benchmark with before/after numbers in the PR.

## Commit identity

Commit with the email address linked to your GitHub account, or with your GitHub
`noreply` address.
