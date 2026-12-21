# Instructions for ducktory-workbench-docker

This file conforms to BCP 14.

- Write US English everywhere: identifiers, docs, changelog entries, commit messages and pull request text.
- Write no comments that say what the code already says.
- The protocol this provider speaks is `docs/execution/workbench-provider-protocol.md` in arig-si/matara. Follow it; do not restate it here.
- Name things by what they are. Matara stays in protocol and code names; the product is Ducktory.
- Run only the tests you touched locally; CI runs the rest. Tests that need Docker are marked `#[ignore]` and run with `cargo test -- --ignored`.
- Commit with `git commit -s`. Merge `main` into a pushed branch; do not rebase it.
- Add a line under `## [Unreleased]` in CHANGELOG.md for every user-visible change, as CONTRIBUTING.md describes.
