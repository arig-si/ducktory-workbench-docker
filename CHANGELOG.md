# Changelog

All notable changes to ducktory-workbench-docker are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- The provider reads its configuration file, connects to Matara with its token, initializes, answers `offers/list` and keeps the connection alive. After a drop it connects again, waiting longer after each failed attempt, as the closing code says. (#2)
- A Workbench is one container of its offer's image, kept running. `workbench/create` answers at once and `workbench/changed` follows with `ready` or `failed`. `workbench/list` and `workbench/destroy` work, and capacity counts Workbenches. After a restart the provider finds its Workbenches again from Docker's labels. (#3)
- `agent/start` runs the Harness's `command` inside the Workbench's container with the variables of its `env_file`. The agent's stdout lines become `client/message`, each `agent/message` becomes a line on its stdin, and `agent/exited` carries the exit code. `agent/attach` replays the messages a dropped connection missed, or answers "Messages gone" when the provider no longer keeps them. A Harness that is not configured gets "Unsupported Harness". (#4)
- The README says what the provider is, how to configure and run it, and how it reacts to the server's closing codes. (#5)
- The repository skeleton: a Rust crate and CI. (#1)
