# Agent context: local implementation and handoff

Phases 1 and 2 passed local verification. Nothing has been pushed, deployed,
or opened to customers. Phase 1 is preserved on `phase1-agent-context` at
`9331cd8defc210a4e93726a225efc8b2f49a30bc`; Phase 2 is on `phase2-agent-context`.

## What exists

- **Phase 1:** Off-by-default typed HTTP routes for private memory put,
  correction, recall, expiry and forget; and immutable versioned knowledge
  ingest, compare-and-publish, search and citations. Both use caller vectors
  and one bounded exact-cosine path over a durable SlateDB writer snapshot.
  Projects have distinct graph cells; credentials select the project and
  subject, and each project has a persisted embedding model/dimension.
- **Phase 2:** A trusted operator CLI invites developers into preconfigured
  cells and issues separate read/write keys that can be rotated or revoked
  without restarting. Memory adds owner listing and slot quotas. Knowledge
  adds durable submit/run/status jobs, a configurable embeddings adapter
  plus BYO vectors, per-revision reader lists, and source deletion. Old jobs
  cannot overwrite a newer revision or resurrect a deleted source. Provider
  errors leave the previous good revision active. An independent receipt
  makes old graph restores fail closed instead of reviving deleted data.

The routes and auth live in [`src/client/context.rs`](src/client/context.rs),
snapshot retrieval and mutations in [`storage.rs`](src/client/context/storage.rs),
preview credentials, receipts and adapter in [`preview.rs`](src/client/context/preview.rs),
and the durable job state machine in [`jobs.rs`](src/client/context/preview/jobs.rs).
The existing public listener mounts the routes in
[`graph-node.rs`](src/bin/graph-node.rs); Bolt and the existing Cypher HTTP
route do not use the context implementation.

## Usage

- [Phase 1 setup and HTTP contract](examples/agent-context/README.md), with
  the server-side [`quickstart.ts`](examples/agent-context/quickstart.ts).
- [Private preview operator and SDK instructions](examples/agent-context/PREVIEW.md),
  with [`operator.ts`](examples/agent-context/operator.ts) and
  [`preview.ts`](examples/agent-context/preview.ts). The operator uses
  `init`, `invite`, `grant`, `rotate` and `revoke` against trusted local state.
  `GRAPH_AGENT_CONTEXT=true` enables Phase 1; also setting
  `GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR` selects preview mode. Both use
  `GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE`. Keep the current credentials and
  guard directory **outside** the graph backup and restore target.

## Verification

Local Ubuntu 24.04, four AMD EPYC vCPUs, 15 GiB RAM, Rust 1.99, Node 24.
Install the [native prerequisites](examples/agent-context/README.md#verify-locally)
and set `LAGRAPH_LIB_DIR` to the pinned Linux archive's directory. The
following commands ran in this workspace:

| Command | Result |
| --- | --- |
| `just native-check`, `just fmt-check`, `just clippy-client-protocols` | Passed |
| `just check` | Passed at the Phase 1 head; two pre-existing dead-code warnings |
| `just test-agent-context` | 15/15 live HTTP/SlateDB checks on both phase heads |
| `just test-agent-context-preview` | 9/9 live checks, including both SDK workflows in two clean projects, local provider failures, quotas, live rotation/revocation, stale-store rejection and current-store recovery |
| `RUST_MIN_STACK=33554432 PYTHON="$HOME/.capy/work/hydradb/venv/bin/python" bash scripts/runtime_smoke.sh` | `runtime-smoke-ok` for existing Bolt and HTTP on both phase heads |
| `just test-client-protocols`, `just test-server-runtime` | Built successfully at the Phase 1 head; zero Rust tests discovered, not functional passes |
| `just bench-agent-context` | Phase 1: 960/960 optimized local requests at 384 and 1,536 dimensions. At 4,096 chunks, 1,536 dimensions and eight clients, p95 1.20 s; a contended run reached 1.99 s against the 2 s deadline. |
| `just bench-agent-context-preview` | Phase 2: 192/192 optimized local requests at 1,536 dimensions, top-10; eight-client p95 181.11 ms at 512 chunks and 79.25 ms at 128 facts. Publication of a 513th chunk was rejected. |

The benchmarks used a release build and loopback HTTP, real local SlateDB
and synthetic vectors. In this workspace the release recipes used
`CARGO_BUILD_JOBS=3 CARGO_TARGET_DIR=/workspace/hydradb/target/context-bench`.
The TypeScript files also passed a strict, no-emit check:

```bash
"$HOME/.capy/work/hydradb/ts/node_modules/.bin/tsc" --noEmit --strict \
  --module esnext --moduleResolution bundler --allowImportingTsExtensions \
  --target es2022 --typeRoots "$HOME/.capy/work/hydradb/ts/node_modules/@types" \
  --types node examples/agent-context/*.ts
```

## Limits and next gate

Preview caps are 1,536 dimensions, 512 active chunks per product version,
128 memory slots per owner, eight admitted requests and a two-second search
deadline. Jobs are caller-driven; the lifetime project budget is 512
reserved adapter chunks, including failures, not a billing guarantee.
Deletion changes visibility; it is not immediate physical erasure. The local
receipt directory supports one process and must not be rolled back with a
graph restore.

Before opening preview, independently review and run remote CI after
delivery is authorized. Validate the intended TLS staging deployment,
object store, writer failover and restore runbook. Review retention and
provider terms, validate actual provider cost and latency with separate
authorization, and measure repeat use and retrieval/citation quality with
invited builders. None of those gates has run. Do not advance to Phase 3 or
add ANN/graph ranking on the strength of these local measurements.
