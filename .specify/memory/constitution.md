<!--
Sync Impact Report
- Version: (template) → 1.0.0
- Initial ratification: all principles and sections defined for 01Cloud CI.
- Templates: plan/spec/tasks templates are compatible; the plan's "Constitution Check" gate maps to Principles I–VI.
- Follow-up TODOs: none
-->
# 01Cloud CI Constitution

## Core Principles

### I. Kubernetes- and Tekton-Native

01Cloud CI orchestrates CI through standard Tekton resources. It never invents its own pipeline language.
- Pipelines, Tasks and PipelineRuns MUST use the stable `tekton.dev/v1` API. New code MUST NOT add `v1beta1` usage.
- The cluster MUST be reached through the official clientsets (`k8s.io/client-go`, Tekton `versioned` clientset). Do not shell out to `kubectl` or `tkn`.
- The resources the service creates (Namespaces, Secrets, PVCs, RBAC) MUST be idempotent. Get-or-create is the expected pattern, and running the same event twice MUST NOT fail or create duplicates.

### II. Event-Driven and Backend-Agnostic

All work starts from `build` and `stop` events arriving through a message backend.
- Google Pub/Sub and RabbitMQ MUST remain interchangeable behind the shared message helper. Feature logic MUST NOT import a specific backend client.
- Message payload shapes (`model/`) are a public contract. Changing one requires a spec, a CHANGELOG entry and backward compatibility or a documented migration.
- A failure to process an event MUST be logged with its event and run identifiers. It MUST NOT crash the process.

### III. Tested Changes (NON-NEGOTIABLE)

- Every behaviour change MUST include or update Go tests (`go test ./...`), and they MUST pass before merge.
- Logic that touches the cluster MUST be testable with fake clientsets (`k8s.io/client-go/kubernetes/fake` or Tekton fakes), without a live cluster.
- Bug fixes MUST include a regression test that fails without the fix.

### IV. Secure by Default

- Secrets (registry credentials, git tokens, cloud keys) MUST only travel as Kubernetes Secrets. They MUST NOT be logged, put in events or streamed over the websocket.
- RBAC created for pipelines MUST follow least privilege and be scoped to the pipeline namespace.
- `govulncheck ./...` MUST be run before every release. Any reachable finding with a fixed version MUST be upgraded. Findings with no upstream fix MUST be recorded in the release notes, along with the reason they do not apply or how they are mitigated.
- Go is pinned in `go.mod` (`go` and `toolchain` directives) to a supported upstream release. Bump it when an older release loses upstream support.

### V. Observable Operations

- Logging uses `logrus`, with levels used meaningfully. Errors are wrapped with context and logged once.
- Pipeline logs and status MUST be streamed to clients in real time, and a client disconnecting MUST NOT leak goroutines or watchers.
- Configuration comes from environment variables (`.env.sample` documents every key). Adding a key MUST update `.env.sample` and the README.

### VI. Simplicity

- Prefer the standard library and the existing dependencies. A new direct dependency needs a stated reason in the plan.
- No speculative abstractions: build what the current spec needs (YAGNI).
- Code MUST pass `go vet ./...` and `golangci-lint run ./...` with no new suppressions unless they are justified inline.

## Technology and Compatibility Constraints

- Language: Go (version pinned by `go.mod`'s `toolchain` directive). Build uses `CGO_ENABLED=0`, and the image runs on Alpine.
- Platform: Kubernetes with Tekton Pipelines v1.x installed. Kubernetes client libraries (`k8s.io/*`) MUST stay compatible with the pinned Tekton release, and their minors MUST move in lockstep.
- Messaging: Google Pub/Sub or RabbitMQ.
- License: Apache-2.0. New files carry the project's license header, and third-party code needs a compatible license.

## Development Workflow and Quality Gates

- Non-trivial features go through Spec Kit: `/speckit-specify` → (`/speckit-clarify`) → `/speckit-plan` → `/speckit-tasks` → `/speckit-implement` → `/speckit-converge`. Spec artifacts under `specs/` are committed with the code.
- Commits follow Conventional Commits as enforced by `commitlint.config.cjs` (lowercase type, header ≤ 72 chars, no trailing period).
- Branches follow the prefixes the CI workflows watch (`feat/`, `fix/`, `chore/`, `refactor/`, …). PRs must pass lint, tests and pre-commit.
- User-visible changes MUST be recorded in `CHANGELOG/`.

## Governance

This constitution supersedes conflicting practice in this repository. Every plan's "Constitution Check" and every PR review MUST verify compliance, and any deviation MUST be justified in the plan's Complexity Tracking table.

Amendments are made by PR that updates this file, bumps the version (MAJOR: a principle is removed or redefined; MINOR: a principle or section is added; PATCH: clarifications) and updates any dependent Spec Kit templates.

**Version**: 1.0.0 | **Ratified**: 2026-12-04 | **Last Amended**: 2026-12-04
