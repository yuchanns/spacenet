---
name: deslopify
description: Survey SpaceNet for needless complexity or redundant Go and Lua tests, review a cleanup diff, or implement selected findings. Use for SpaceNet simplification, test deduplication, and follow-up cleanup rounds.
---

# Deslopify SpaceNet

## Survey

Start read-only. Use the requested revision, otherwise the latest available upstream main. Record its SHA and any freshness limit. Read another revision through Git or an isolated checkout. Leave the user's branch and files alone. For a PR compare its actual merge base to the current head on every pass. Check earlier decisions and open work before repeating a finding.

Follow one behavior from its public Go or Lua entry point through the actor, host binding and observable result. For a repository pass, enumerate modules from go.work, then account for the root, cmd, every contrib, embedded Lua, tests and CI. Root `go test ./...` alone misses nested modules. Identify which Lua files come from scripts/sync_skynet_lua.py and which SpaceNet owns. Compare compatibility claims to the pinned third_party/skynet and the selected MoeLua version.

Ask what real caller, state transition or result would change if a piece disappeared.

- Prefer existing Go, MoeLua and Lua 5.5 operations. Check input contracts at the producer before eliminating checks. Preserve multiple returns, nil, embedded NULs, error identity and integer conversions where they cross a boundary.
- Trace message and buffer ownership, GC roots, coroutine suspension, cancellation and teardown. A borrowed view may expire on the next VM call. A retry before queuing, failure during I/O and abort after headers can have different observers. Keep distinct guarantees even when code looks similar.
- Look for repeated scans, conversions, allocations and extra crossings. Check common workloads before claiming a speedup. Reuse capacity only while ownership is exclusive. Keep independent modules buildable without new runtime dependencies for test convenience.

### Tests

Read inside table rows, raw Lua strings, subtests and upstream script drivers. Compare **entry point, input, state or timing, observable result, failure caught** for each assertion. Search adjacent suites, upstream scripts and dependency tests. A unique assertion protects only its own behavior. Record where each distinct guarantee will live before deleting its neighbors.

- Keep the shortest real path that would fail on the regression. Combine identical input rows. Preserve independent oracles such as exact bytes, a resource count after close, a native fixture or a CLI exit status. A round trip can hide a shared mistake.
- Share repeated startup and cleanup within a package when lifetimes agree. Keep intentional ordering visible, especially when closing a node is the action under test. Check that failed startup, a missing event or a timeout actually fails. Avoid tests that only echo a literal, exercise a dependency alone, or restate the setup.
- Organize by behavior and owner. Remove migration, reviewer, ticket and round labels from names, fixture paths, logs and comments. Preserve versions that are part of a real protocol. Keep exploratory probes out of the permanent suite.

Report ranked findings with source ranges, the matching path, the proposed deletion or destination, what must survive and a discriminating check. Separate possible bugs or public changes from cleanup. Mark unverified claims. A survey can end with no changes. Stop after reporting unless implementation was requested.

## Implement selected findings

Apply only agreed items. Keep tests and production boundaries clear. Use the existing real runtime and fixtures. For synced Lua use the repository's source and sync process. Avoid new compatibility layers, test-only production hooks and general harnesses. Preserve unrelated changes.

For each selected item compare the final diff with the inventory. Locate the surviving assertion or explain why none is needed. Reproduce the prior failure or use a disposable negative control when two tests might differ. Check the actual failure reason. A green suite, unchanged coverage or fewer lines alone cannot establish equivalence.

Use the affected CI commands in .github/workflows/ci.yml and check reverse dependencies with .github/scripts/plan.py. With the pinned submodule present, a full workspace sweep is:

```bash
set -e
python3 scripts/sync_skynet_lua.py --check
modules=()
while IFS= read -r m; do
  modules+=("$m")
done < <(go work edit -json | python3 -c 'import json,sys
for use in json.load(sys.stdin)["Use"]: print(use["DiskPath"])')
packages=("${modules[@]/%//...}")
CGO_ENABLED=0 go build "${packages[@]}"
go vet "${packages[@]}"
go test -count=1 -timeout 5m "${packages[@]}"
go test -tags moeluanojit -count=1 -timeout 5m "${packages[@]}"
go test -race -count=1 -timeout 10m "${packages[@]}"
for module in "${modules[@]}"; do
  (cd "$module" && GOWORK=off go test -count=1 -timeout 5m ./...)
done
```

Run race where supported. Keep suites using fixed ports sequential. Distinguish a requested JIT flag from an enabled JIT. Report skips, external services, unsupported platforms, and independent builds using a published dependency. For performance claims compare the same workload and toolchain on the base and final tree. Return the decisions, checks and remaining gaps. Open or merge a PR only within the caller's authorization.
