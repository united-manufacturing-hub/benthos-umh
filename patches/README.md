# Updating Redpanda Connect

benthos-umh ships a patched copy of the Redpanda Connect module that `go.mod` pins. This page is for a pull request that moves `github.com/redpanda-data/connect/v4` to a new version, usually Renovate's, or that changes a patch. What the patches do is described in the `Makefile`, above `CONNECT_PKG`.

Such a pull request needs three things: patches that still apply and still work, changelog entries for what users will notice, and a look at the security advisories.

## Check the patches

Run these on every update, even when the patches apply cleanly:

```bash
make patch-connect           # applies patches/*.patch to a copy in .connect-patched/
make test-connect-patches    # the tests the patches carry
make test-connect-upstream   # upstream's own tests of the patched packages, takes minutes
make test-uns-patched        # our uns input with compatibility.reliable_delivery: true
make build                   # fails if the binary is not patched
```

A patch that applies is not yet correct. Read upstream's diff of `internal/impl/kafka/franz_reader_ordered.go` and keep these rules:

- The offset of every record the key filter drops still reaches the checkpointer. When the last record of a fetch is dropped, a placeholder (`isPlaceholder()`, `m == nil`) keeps its offset and is never delivered. Upstream code that reads `messageWithRecord.m` must handle a placeholder.
- `pop` acks a batch that holds only placeholders itself, `push` collapses consecutive placeholders into one, and the commit stays behind the revoked-partition check in `releaseLocked`.
- `connect-redpanda-forward.patch` calls a function that `connect-key-filter.patch` adds, so it must sort after it.
- Every upstream file a patch touches carries the "Modified by UMH Systems GmbH" notice (Apache-2.0 §4(b)).

## Regenerate a patch that no longer applies

1. `make patch-connect` stops at the first patch that does not apply. The patches before it are applied in `.connect-patched/`, a throwaway git repository.
2. In `.connect-patched/`, commit that state:

   ```bash
   git add -A -f && git -c user.name=me -c user.email=me@localhost -c commit.gpgsign=false commit -qm base
   ```

3. Apply the failing patch with `git apply --reject ../patches/<name>.patch` and fix each `.rej` hunk by hand.
4. Delete the `.rej` files, run `git add -A -f` and write the patch back with `git diff --cached > ../patches/<name>.patch`.
5. Run `make patch-connect` again for the next patch, then the checks above.

## Write the changelog entries

Read the upstream `CHANGELOG.md` of every version the update skips. It can be incomplete: v4.124.0 also changed which records `kafka_franz` delivers after a rebalance (#5396) and does not list it. So read the upstream diff of `internal/impl/kafka/` too.

1. Write one `improvements` entry that names the old and the new version and links the upstream release notes, e.g. `Updated the bundled Redpanda Connect components from v4.117.0 to v4.118.0. … See the [Redpanda Connect v4.118.0 release notes](https://github.com/redpanda-data/connect/releases/tag/v4.118.0) for the full list`.
2. Write one entry for each upstream change that a benthos-umh user can reach: `fixes` for Fixed, `improvements` for Added and Changed, and `action` when the user has to do something. Use `new` only for what [the handbook's changelog page](https://engineering.umh.app/engineering/development-process/how-to-ship/changelog.md#which-section) counts as a New Feature, such as a new input.
3. Skip what users cannot reach:
   - Components that are not in our binary: `go list -deps ./cmd/benthos` does not list their `internal/impl/...` package. benthos-umh imports only `public/bundle/free/v4` (see `cmd/benthos/bundle/package.go`).
   - Components that call `license.CheckRunningEnterprise`, because they need a Redpanda license (e.g. `postgres_cdc`).
   - Changes to the Go API only, enterprise CLI features (e.g. the telemetry pipeline ID) and internal refactors.

   The `enterprise` mark in upstream's `internal/plugins/info.csv` is not enough: in v4.123.0 `aws_dynamodb_cdc` has it, but it is in our binary and runs without a license. v4.124.0 adds the license check, so the input stops working for our users. Such a change needs an `action` entry.
4. Check the libraries our own plugins use, which the same pull request often updates (e.g. franz-go, which the `uns` input and output use). Write an entry for a fix that a user of our plugin would notice, under our plugin's name. With `compatibility.reliable_delivery: true` the `uns` input runs on upstream's `redpanda` input, so check that one too.

Start an entry with the component's public name and its config name, e.g. `Kafka output (kafka) with idempotent_write enabled now starts`, not with `Redpanda Connect:`. Read the upstream diff when the upstream entry does not say what the user saw go wrong. If the update also clears a security advisory, the handbook's [vulnerable dependencies](https://engineering.umh.app/engineering/development-process/how-to-build/tickets/security/vulnerable-dependencies.md) page decides that entry.

## Check the advisories

`go version -m` shows Connect as `=> ./.connect-patched (devel)`, so vulnerability scanners that read the binary or the image do not match it against Connect's advisories. Scanners that read `go.mod` still see the pinned version and match it. Check the [Connect advisories](https://github.com/redpanda-data/connect/security/advisories) for the pinned version by hand. ENG-8895 owns that check while we carry the patches.
