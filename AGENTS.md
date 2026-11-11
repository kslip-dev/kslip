# Guide for AI agents working on Slipway

Read [CONTRIBUTING.md](CONTRIBUTING.md) first. Its change standards and
documentation standards apply to every change, whoever writes it.

## Commands

| Command | Use |
|---|---|
| `make verify` | Run before every commit. It must pass. |
| `make test` | Unit and integration tests. |
| `make generate manifests` | Regenerate code and manifests after changing API types or RBAC markers. |
| `make e2e-up`, `make test-e2e` | Create a kind cluster with kagent and Slipway, and run the end-to-end tests in it. |
| `make lint-fix` | Apply formatter and linter fixes. |
| `make help` | List every target. |

Run tests through `make`, which supplies the local API server binaries and the
pinned Helm binary the tests need.

## Rules

- **Complete changes.** A commit carries code, tests, documentation and chart
  updates together, and leaves the project finished for the scope it covers.
- **Documentation describes the system as it is.** Present tense, behavior that
  exists, no dates, status or plans. `make verify-docs` enforces this for
  Markdown files and API type comments.
- **No markers for unfinished work** in any file.
- **API fields ship with their behavior.** Add nothing ahead of the code that
  implements it.
- **Generated files are never edited by hand.**
  [docs/development.md](docs/development.md#changing-the-api) lists them.
- **Sign off commits** with `git commit --signoff`.

## Layout

[docs/development.md](docs/development.md) describes the repository layout and
the tests.
