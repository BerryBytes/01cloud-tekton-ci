# About 01Cloud CI

01Cloud CI is a Tekton-powered, Kubernetes-native continuous integration orchestrator built for teams that want pipeline execution to stay close to their infrastructure and source code.

The service listens for CI events such as `build-workflow` and `stop-workflow`, reads Tekton manifests from the target repository, and applies those resources directly to a Kubernetes cluster. This makes it possible to run repository-defined pipelines without depending on a proprietary CI DSL or a separate pipeline authoring system.

## What It Does

- Triggers Tekton pipeline execution from event messages
- Supports both Google Pub/Sub and RabbitMQ as message backends
- Applies pipeline, task, and pipeline run manifests from the repository
- Manages supporting Kubernetes resources such as namespaces and secrets
- Streams pipeline events and logs for real-time execution visibility

## Why It Matters

01Cloud CI helps teams standardize CI around open Kubernetes and Tekton resources while keeping workflows portable, transparent, and version-controlled. Pipelines live with application code, infrastructure stays in the team's control, and the event-driven design fits cleanly into cloud-native platform workflows.

## Best Fit

This project is a strong fit for platform and DevOps teams that:

- run workloads on Kubernetes
- want Tekton as the execution engine for CI
- prefer repository-based pipeline definitions
- need flexible event ingestion through Pub/Sub or RabbitMQ

## Technology Snapshot

- Language: Go
- Runtime model: long-running event listener
- CI engine: Tekton Pipelines
- Target platform: Kubernetes
- Messaging: Google Pub/Sub or RabbitMQ
- License: Apache License 2.0
