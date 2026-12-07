# Contributing to 01Cloud CI

Thanks for your interest in contributing.

## Ways to Contribute

### Report Bugs

Open a GitHub issue and include:

- What happened
- Expected behavior
- Steps to reproduce
- Environment details (OS, Go version, Kubernetes/Tekton versions)
- Relevant logs or screenshots

### Suggest Features

Open a GitHub issue with:

- The problem statement
- Proposed solution
- Alternatives considered
- Scope and impact

## Development Setup

### Prerequisites

- Go 1.27.4+
- Access to a Kubernetes cluster with Tekton installed
- Message backend configured (Pub/Sub or RabbitMQ)

### Local Setup

1. Fork and clone this repository.
2. Create a branch (see naming conventions below).
3. Copy env template and update values:

	```bash
	cp .env.sample .env
	```

4. Install dependencies:

	```bash
	go mod tidy
	```

5. Run checks:

	```bash
	go test ./...
	golangci-lint run ./...
	```

6. Start locally:

	```bash
	go run .
	```

## Branch Naming Convention

Use one of the following prefixes:

- `feat/<short-description>`
- `fix/<short-description>`
- `docs/<short-description>`
- `refactor/<short-description>`
- `test/<short-description>`
- `chore/<short-description>`

Examples:

- `feat/rabbitmq-retry`
- `fix/pipeline-namespace-validation`

## Pull Request Process

1. Ensure your branch is up to date with the target branch.
2. Keep PRs focused and small.
3. Fill in the PR template completely.
4. Link related issue(s) using `Closes #<issue-number>`.
5. Ensure CI checks pass.
6. Address review comments and update tests/docs where needed.

### PR Checklist

- [ ] Code compiles and tests pass
- [ ] Lint passes
- [ ] Docs/README updated (if behavior changed)
- [ ] No secrets or credentials added
- [ ] Backward compatibility considered

## Coding Standards

- Follow idiomatic Go patterns
- Run `gofmt` (or `go fmt ./...`) on changed files
- Keep functions focused and maintainable
- Return meaningful errors and avoid swallowing failures
- Prefer structured logs and avoid logging sensitive data
- Add/update tests for new logic and bug fixes

## Commit Message Convention

This repository follows Conventional Commits. Use:

`<type>(<scope>): <short summary>`

Examples:

- `feat(tekton): add task-level timeout parsing`
- `fix(secret): avoid nil env var dereference`

## Code of Conduct

By participating, you agree to follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## License

By contributing, you agree that your contributions will be licensed under the
[Apache License 2.0](LICENSE). Please preserve existing license headers and
include the project `NOTICE` file in redistributions when required.
