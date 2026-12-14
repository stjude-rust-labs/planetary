# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

* Added `podLabels` and `podAnnotations` values for the API, orchestrator, monitor, migration, and task pods ([#59](https://github.com/stjude-rust-labs/planetary/pull/59)).

## v0.2.0 (2026-10-07)

### Added

* Added `local.storage` to support local inputs and outputs ([#41](https://github.com/stjude-rust-labs/planetary/pull/41)).
* Added `transporter.storage.azure` values for Azure Storage authentication ([#27](https://github.com/stjude-rust-labs/planetary/pull/27)).
* Added a 15 minute TTL on the migration job ([#25](https://github.com/stjude-rust-labs/planetary/pull/25)).
* Addes dynamic egress network policy additions for cloud and user exceptions ([#34](https://github.com/stjude-rust-labs/planetary/pull/34)).
* Added optional per-container task resource usage sampling with kubelet TLS
  configuration
  ([#48](https://github.com/stjude-rust-labs/planetary/pull/48)).
* Added `task.storageClass` for selecting the task PVC StorageClass ([#52](https://github.com/stjude-rust-labs/planetary/pull/52)).

### Fixed

* Fixed the task pod's `outputs` container so that it also mounts the task's
  input files at the same paths the executors used. Previously, a task's
  work directory could still contain symlinks pointing at input files (for
  example, if the task's own cleanup step never ran because the task
  failed), and the `outputs` container had no way to resolve such
  symlinks, causing the output sweep to fail with a misleading "no such
  file or directory" error that masked the task's real failure. ([#50](https://github.com/stjude-rust-labs/planetary/pull/50))

## v0.1.0 (2025-10-13)

### Added

* Added automatic database migrations via a Kubernetes Job that runs on chart installation and upgrade ([#24](https://github.com/stjude-rust-labs/planetary/pull/24)).
* Added optional pod-based PostgreSQL database to Helm chart ([#23](https://github.com/stjude-rust-labs/planetary/pull/23)).
