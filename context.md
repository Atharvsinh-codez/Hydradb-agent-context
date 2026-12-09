# Agent context: local implementation and handoff

This is a local-only handoff. Nothing has been pushed, deployed, or opened to
customers. Phase 1 is preserved on `phase1-agent-context` at
`9331cd8defc210a4e93726a225efc8b2f49a30bc`; Phase 2 is preserved on
`phase2-agent-context` at `c60968da681a720458831b74fdcd5224ebbba451`.
The operational baseline is on `phase3-agent-context` at
`b97efa3187b43df41f44701430c0dc0dbfcadcb7`. The independent-review fixes
are on `phase3-agent-context-remediation`, pending re-review.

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
- **Phase 3:** Scoped, paged export with exact vectors, confirmed bulk
  memory deletion, per-project context pause/resume, and bounded,
  content-free admin metrics. The full receipt is still checked on reads
  from the durable writer. Workload-specific visibility fences and
  bounded read retries reduce failed reads during concurrent changes
  without returning stale deletes or revoked content. The runbook covers
  telemetry, safe restore, retention boundaries, and rollback.
- **Independent-review remediation:** Every acknowledged source delete
  advances a persisted generation, even on a tombstone. Older pending
  and staged jobs cannot publish; a new job binds its ACL to the generation
  it observed. Replacement jobs inherit readers by default. New sources are
  private to the submitter unless the publisher sets readers or explicitly
  shares with the project. The operator reserves retired subject IDs and
  validates candidate manifests with the target node before installing
  them. SDK requests require HTTPS by default, reject redirects, and allow
  plaintext only through an explicit literal-loopback fixture option.

The routes and auth live in [`src/client/context.rs`](src/client/context.rs),
snapshot retrieval and mutations in [`storage.rs`](src/client/context/storage.rs),
preview credentials, receipts and adapter in [`preview.rs`](src/client/context/preview.rs),
and the durable job state machine in [`jobs.rs`](src/client/context/preview/jobs.rs).
Phase 3 metrics live in [`ops.rs`](src/client/context/ops.rs) and typed
export/owner deletion in [`lifecycle.rs`](src/client/context/storage/lifecycle.rs).
The existing public listener mounts the routes in
[`graph-node.rs`](src/bin/graph-node.rs); Bolt and the existing Cypher HTTP
route do not use the context implementation.

## Usage

- [First ten minutes](examples/agent-context/FIRST-TEN-MINUTES.md): build the
  local preview node with `just build-agent-context-node` if needed, then copy
  the walkthrough from the repository root. It starts a fresh loopback-only
  fixture, issues scoped bundles with the operator, and uses the TypeScript
  SDK with supplied vectors. It does not require an embedding provider.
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
- [Operations runbook](examples/agent-context/OPERATIONS.md): export on
  `POST /v1/context/export`, bulk owner deletion on `DELETE /v1/memories`,
  `pause PROJECT` / `resume PROJECT` in the operator CLI, and signals on
  the existing internal `/metrics` listener.

## Verification

JAD-13: on a fresh Ubuntu 24.04 workspace with Rust 1.99 and Node 24,
the cold dev node build took 166.87 s (excluding native setup). The
copied walkthrough passed twice on fresh stores: ready-node work
took 0.669 s and 0.499 s, and the non-build walkthroughs including startup and
cleanup took 1.06 s and 0.78 s. The second run had only a loopback network
interface. It verified credential scopes, private cross-session recall,
forgetting, and the current knowledge revision and citation. These are agent
rehearsals, not external human onboarding or latency measurements; external
developer validation is still open. No Phase 4 checks were rerun.

Local Ubuntu 24.04, four AMD EPYC vCPUs, 15 GiB RAM, Rust 1.99, Node 24.
Install the [native prerequisites](examples/agent-context/README.md#verify-locally)
and set `LAGRAPH_LIB_DIR` to the pinned Linux archive's directory. The
following commands ran in this workspace:

| Command | Result |
| --- | --- |
| `just native-check`, `just fmt-check`, `just clippy-client-protocols` | Passed |
| `just check` | Passed at the Phase 1 head; two pre-existing dead-code warnings |
| `just test-agent-context` | 15/15 live HTTP/SlateDB checks on each phase |
| `just test-agent-context-preview` | 12/12 after review remediation. Includes delete-generation and ACL invariants, operator preflight and retired IDs, two clean projects, provider failures, quotas, rotation and stale/current restore. |
| `just test-agent-context-ops` | 5/5 live operations checks: scoped export/delete, canary with graph traffic, eight held jobs and typed rejection of a ninth request, provider fallback, content-free telemetry, and stale/current store restore |
| `RUST_MIN_STACK=33554432 PYTHON="$HOME/.capy/work/hydradb/venv/bin/python" bash scripts/runtime_smoke.sh` | `runtime-smoke-ok` for existing Bolt and HTTP on all three phases and after review remediation |
| `just test-client-protocols`, `just test-server-runtime` | Built successfully at the Phase 1 head; zero Rust tests discovered, not functional passes |
| `just bench-agent-context` | 960/960 on both the original Phase 1 run and the Phase 3 rerun. The rerun p95 was 1.13 s at 4,096 chunks, 1,536 dimensions and eight clients; an earlier contended run approached the 2 s deadline. |
| `just bench-agent-context-preview` | 192/192 on both the original Phase 2 run and the Phase 3 rerun. Rerun eight-client p95 at 1,536 dimensions/top-10: 167.98 ms at 512 chunks and 51.97 ms at 128 facts. Publication of a 513th chunk was rejected. |
| `just bench-agent-context-mixed` | Phase 3: 128/128 reads completed in each of two final runs, alongside 12 deletes, 11 puts and six document replacements per run. At 1,536 dimensions and six clients, p95 was 42–62 ms for memory and 111–164 ms for knowledge, including retries. |

The benchmarks predate the review remediation and were not rerun for it.
They used a release build and loopback HTTP, real local SlateDB
and synthetic vectors. In this workspace the release recipes used
`CARGO_BUILD_JOBS=3 CARGO_TARGET_DIR=/workspace/hydradb/target/context-bench`.
The TypeScript files also passed a strict, no-emit check:

```bash
"$HOME/.capy/work/hydradb/ts/node_modules/.bin/tsc" --noEmit --strict \
  --module esnext --moduleResolution bundler --allowImportingTsExtensions \
  --target es2022 --typeRoots "$HOME/.capy/work/hydradb/ts/node_modules/@types" \
--types node examples/agent-context/*.ts
```

The operations restore drills rejected an older store in 200–205 ms from
node start and reopened the already-restored current store in 129–137 ms.
These are fixture timings, not backup-transfer time or production RTO/RPO.
The mixed run before full bounded retries refused 36 of 128 reads. The
final repeat completed 128/128 with 24 internal snapshot retries, without
relaxing the freshness checks. Sustained mixed-load availability still
needs validation on the intended deployment.

## Limits and next gate

Preview caps are 1,536 dimensions, 512 active chunks per product version,
128 memory slots per owner, eight admitted requests and a two-second search
deadline. Jobs are caller-driven; the lifetime project budget is 512
reserved adapter chunks, including failures, not a billing guarantee.
Deletion changes visibility; it is not immediate physical erasure. The local
receipt directory supports one process and must not be rolled back with a
graph restore.

Before upgrading older preview fixtures, populate `subject_ids` using the
complete active and retired identity inventory; the manifest checker will
reject missing inventory. Submit fresh jobs for any pre-generation pending
or staged work. Review already-published legacy ACLs before activation.
Revocation stops new admission and fences successful responses, but work
already admitted can still perform mutations or provider calls. The release
owner must accept that contract or require commit/egress fencing before
external activation; isolate ingress and drain for maintenance. The restore
runbook now requires positive scoped probes on an isolated, unpaused
validation path as well as checks that deleted data and revoked keys stay
unavailable.

Before opening preview, independently review and run remote CI after
delivery is authorized. Validate the intended TLS staging deployment,
object store, writer failover and restore runbook. Review retention and
provider terms, validate actual provider cost and latency with separate
authorization, and measure repeat use and retrieval/citation quality with
invited builders. Production release-owner signoff, support readiness and
retention approval are still required. None of those gates has run. Do not
advance to demand-gated Phase 4 or add ANN/graph ranking on the strength of
these local measurements.
