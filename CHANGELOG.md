# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Open-source governance files (`CODE_OF_CONDUCT.md`, issue templates, PR template, `CODEOWNERS`)
- Improved contributor and security documentation
- Expanded setup and configuration docs in `README.md`
- CI variables in custom steps, and as Docker build arguments for names the Dockerfile declares with `ARG`

### Changed
- A pipeline now stops with an error if its CI variables can't be saved or loaded, or a custom step's task can't be created. Before, it ran without them.
- CI variables that are numbers, lists or objects are passed as JSON: `30000000` instead of `3e+07`, `{"a":"b"}` instead of `map[a:b]`. Null is empty instead of `<nil>`.
- A step's own variable wins over a CI variable of the same name

### Fixed
- CI variables no longer remove a step's own variables, such as `DOCKER_URL`
- Custom pipelines get the current CI variables
- Custom pipeline files can start with `---`, or contain `---` inside a value such as a certificate
- Crash on a custom pipeline file without an extension

## [1.0.0] - 2026-03-30

### Added
- Initial public release of 01Cloud CI
- Tekton pipeline orchestration and runtime resource management
- Pub/Sub and RabbitMQ event-driven trigger support
- Real-time execution and log streaming components
