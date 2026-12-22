# CLAUDE.md

benthos-umh extends Benthos (Redpanda Connect) with industrial protocol inputs, processors and the UNS output. UNS means Unified Namespace: the topic tree under `umh.v1.` that all UMH data is written to. A time-series payload and a relational payload never share a topic. Relational data uses the `_raw` data contract (see umh-core's [data contracts](https://docs.umh.app/usage/data-modeling/data-contracts)). In production umh-core generates each benthos config from a template and runs the process under S6 (see the root `CLAUDE.md` of the united-manufacturing-hub repo).

Pull requests target `staging`, the default branch. `main` still exists but is no longer used.

## Engineering Handbook

The [UMH Engineering Handbook](https://engineering.umh.app) describes how we build, test and ship. Reviewers check our work against its rules. https://engineering.umh.app/llms.txt lists every page. It also says how to ask the handbook a question.

Before you start any work, such as code, a pull request or a ticket, read every page whose rules apply to it. Ask the handbook about anything those pages do not answer. Before you hand the work to someone else, check it against those pages.

## Build and test

```bash
make build                    # binary at tmp/bin/benthos
make run CONFIG=config/stdout.yaml LOG_LEVEL=debug
tmp/bin/benthos lint config/stdout.yaml
make test-<plugin>            # one plugin; list them with: grep -E '^(test|bench)-' Makefile
make test                     # all suites except the reliable_delivery specs, which make test-uns-patched runs
make lint
make license-fix              # adds the license header that CI requires in every source file
```

- `make build`, `make run`, the `make test-connect-*` targets and `make test-uns-patched` use a patched copy of Redpanda Connect. `make test`, `make lint` and a plain `go build` use the unpatched module from `go.mod`, so they do not show what we ship.
- Protocol integration tests need a device or simulator. For OPC UA, `.github/workflows/test-opcua.yml` shows how the simulators are started.

## Updating Redpanda Connect

Read [`patches/README.md`](patches/README.md) before you work on a pull request that changes the version of `github.com/redpanda-data/connect/v4`, usually one from Renovate, or on a file in `patches/`. It says how to check and regenerate our patches, which upstream changes need a changelog entry, and which advisories to check by hand.

## Adding a plugin

1. Create `<name>_plugin/` and register the component in `init()`.
2. Add the blank import to `cmd/benthos/bundle/package.go`.
3. Add a `COPY` line for the package to the `Dockerfile`, or the image build fails.
4. Declare each config field with `.Default()`, `.Optional()` and `.Examples()` as the comments on `FieldSpec` in `cmd/schema-export/types.go` describe, because the Management Console renders the form from that schema.
5. Add docs under `docs/input/`, `docs/processing/` or `docs/output/`, and an entry in `docs/SUMMARY.md`.
6. Add a `test-<name>` Make target and a `.github/workflows/test-<name>.yml` with a `workflow_call` trigger, and call that workflow from `ci.yml`.

## Changelog

Add an entry with `make changelog`, which asks for the kind and the text. Without prompts:

```bash
make "$PWD/.tools/changie"   # installs changie
./.tools/changie new --kind fixes --body "OPC UA browse no longer stalls on large address spaces (ENG-1234)"
```

- `.changie.yaml` lists the kinds. Which one to use and how to word the entry is on [the handbook's changelog page](https://engineering.umh.app/engineering/development-process/how-to-ship/changelog.md).
- End the body with the Linear id in parentheses, e.g. `(ENG-1234)`, or `(ENG-1234, ENG-1235)` when an entry combines several tickets. The release workflow removes the ids when it copies the entry into umh-core, but only from the end of a line.
- `CHANGELOG.md` is generated. Do not edit it by hand.

## Releases

Merging the bot's release PR releases. [The handbook](https://engineering.umh.app/engineering/development-process/how-to-ship.md#releases) says how, and what to do when a release fails.
