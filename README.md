# 01Cloud CI

[![Build](https://github.com/berrybytes/01cloud-tekton-ci/actions/workflows/lint.yaml/badge.svg)](https://github.com/berrybytes/01cloud-tekton-ci/actions/workflows/lint.yaml)
[![Release](https://img.shields.io/github/v/release/berrybytes/01cloud-tekton-ci)](https://github.com/berrybytes/01cloud-tekton-ci/releases)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)


A Tekton-powered, Kubernetes-native CI orchestrator that listens for build and stop events and applies pipeline resources directly from repository manifests.

---

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Open Source](#open-source)
- [Contributing](#contributing)
- [Security](#security)
- [License](#license)

---

## Overview

01Cloud CI integrates with your Kubernetes cluster and a message backend (Google Pub/Sub or RabbitMQ) to trigger Tekton pipelines in response to CI events. Pipelines are defined as standard Tekton manifests committed directly in your source repository — no proprietary DSL or external pipeline service required.

---

## Features

- Event-driven workflow execution via `build` and `stop` triggers
- Supports Google Pub/Sub and RabbitMQ message backends
- Dynamically applies Tekton resources from repository manifest files
- Manages Namespace, Secret, and resource lifecycle automatically
- Real-time pipeline log and event streaming

---

## Prerequisites

| Requirement | Version / Notes |
|---|---|
| Go | 1.27.5 or later (pinned via `toolchain` in `go.mod`) |
| Kubernetes | A version supported by Tekton Pipelines v1.19 — see [Tekton's required Kubernetes versions](https://github.com/tektoncd/pipeline#required-kubernetes-version) |
| Tekton Pipelines | v1.x installed in the cluster (client built against v1.19, `tekton.dev/v1` API) |
| Message backend | Google Pub/Sub **or** RabbitMQ (one required) |

---

## Installation

### 1. Clone and prepare

```bash
git clone https://github.com/berrybytes/01cloud-tekton-ci.git
cd 01cloud-tekton-ci
cp .env.sample .env
# Edit .env with your credentials and configuration
```

### 2. Install dependencies

```bash
go mod tidy
```

### 3. Run

**Directly:**

```bash
go run .
```

**Or build a binary first:**

```bash
go build -o 01cloud-ci .
./01cloud-ci
```

---

## Configuration

All configuration is read from environment variables. Use `.env.sample` as your starting point:

```bash
cp .env.sample .env
```

> **Note:** Keep your `.env` file out of version control. It is already listed in `.gitignore`.

| Variable | Required | Description |
|---|---|---|
| `API_SERVER` | Yes | WebSocket/API server base URL |
| `API_SECRET` | Yes | Auth token for server communication |
| `MESSAGE_TYPE` | Yes | Message backend — `pubsub` or `rabbitmq` |
| `GCLOUD_PROJECT` | If Pub/Sub | Google Cloud project ID |
| `GCLOUD_NAMESPACE` | Yes | Namespace prefix used for topics and resources |
| `TEKTON_FILE_PATH` | Yes | Path to the Tekton manifest directory |
| `RABBITMQ_URL` | If RabbitMQ | RabbitMQ connection URL |
| `STORE_TYPE` | Optional | Storage backend selector |
| `MONGO_URL` | Optional | MongoDB connection URI |
| `MONGO_DB` | Optional | MongoDB database name |
| `DEBUG` | Optional | Set to `true` to enable verbose debug logging |

---

## Usage

### Repository manifest structure

Place your Tekton resources under a `.01cloud/` directory at the root of your source repository:

```text
.01cloud/
├── pipeline.yaml
├── pipelinerun.yaml
├── task-clone.yaml
├── task-build-push.yaml
├── task-test.yaml
└── task-lint.yaml
```

The controller will discover and apply these manifests automatically when a build event is received.

### CI variables

An app's CI variables are available as environment variables in every step of its pipeline: the image build, custom steps and tasks from `.01cloud/`. The built-in `git-clone` task doesn't get them.

- **Name clashes:** if a step already defines a variable with the same name, such as `DOCKER_URL`, the step keeps its own value and the CI variable is skipped.
- **Values:** text is passed as entered. Numbers, booleans, lists and objects are passed as JSON.
- **In a Dockerfile:** declare the variable with `ARG`, for example `ARG API_URL`. Only declared variables are passed to `docker build`. Names must use letters, digits and underscores.
- **At runtime:** CI variables are not set in the running app. Use runtime environment variables for that.

> **Warning:** Build arguments can be read from the image history. Don't declare a secret with `ARG`.

If you keep your own copy of `task-build-push.yaml`, copy the build script from [`data.sample/v1/task-build-push.yaml`](data.sample/v1/task-build-push.yaml) to use `ARG`. The names are in `CI_VARIABLE_NAMES`.

### Event topics

| Topic | Effect |
|---|---|
| `build-workflow` | Triggers a new pipeline run |
| `stop-workflow` | Cancels and cleans up a running pipeline |

### Sample payloads

Reference payloads are provided for local testing and development:

- [`data.sample/default.json`](data.sample/default.json) — standard build request
- [`data.sample/cusomcirequest.json`](data.sample/cusomcirequest.json) — custom CI request

---

## Open Source

This repository is maintained as an open source project under the Apache License 2.0.

- Source code is licensed under [Apache License 2.0](LICENSE)
- Project attribution details are provided in [NOTICE](NOTICE)
- Contributions submitted to this repository are accepted under the same Apache-2.0 license unless explicitly stated otherwise

---

## Contributing

Contributions are welcome! Please read the following before opening issues or pull requests:

- [CONTRIBUTING.md](CONTRIBUTING.md) — development workflow, branch conventions, and PR guidelines
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) — community standards and expectations

---

## Security

Please **do not** report security vulnerabilities through public GitHub issues. See [SECURITY.md](SECURITY.md) for responsible disclosure instructions.

---

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution details distributed with the project.
