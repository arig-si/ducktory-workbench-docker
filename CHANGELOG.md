# Changelog

All notable changes to ducktory-workbench-docker are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- The provider reads its configuration file, connects to Matara with its token, initializes, answers `offers/list` and keeps the connection alive. After a drop it connects again, waiting longer after each failed attempt, as the closing code says. (#2)
- The repository skeleton: a Rust crate and CI. (#1)
