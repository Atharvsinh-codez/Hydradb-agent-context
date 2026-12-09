# Agent context (Phase 1 staging)

For the separate invite-only mode, start with the
[local first-ten-minutes exercise](FIRST-TEN-MINUTES.md) or see the
[private preview operator guide](PREVIEW.md).

Use the graph node's public HTTP listener. The typed context routes are absent
unless `GRAPH_AGENT_CONTEXT=true`; the internal HTTP listener never serves them.
Use TLS for staging. `GRAPH_ALLOW_PLAINTEXT=true` in the test harness is for
loopback only. Existing graph/Bolt credentials do not authorize these routes.

## Configure principals and embeddings

Set `GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE` to a trusted, node-local JSON file:

```json
{
  "projects": [{
    "project": "pilot",
    "cell": "cell-0",
    "model": "my-embedding-model:v1",
    "dimension": 1536,
    "principals": [
      {"subject": "verified-user-42", "token_sha256": "<64 hex digits>"},
      {"subject": "document-publisher", "token_sha256": "<64 hex digits>", "publish_knowledge": true}
    ]
  }]
}
```

Assign each pilot its own cell from `GRAPH_CELLS` in the node's configured
namespace and graph. Issue a separate, high-entropy token for each verified
principal (e.g. 32 cryptographically random bytes, base64url encoded). Store its
SHA-256 hex digest in the file and keep the token in the app's server-side
credential store. The app authenticates its caller first and selects that
subject's credential; it never lets the model, browser or request body select a
credential or impersonate a subject. The node selects both project and subject
only from the bearer credential. Restart nodes to change the allowlist; keep it
consistent across staging nodes. Do not use this mapping as public provisioning.

One model ID and dimension bind both workloads in a project. The node persists
that binding on the first write and rejects mismatched configuration on future
access. Supply your own vectors from that model and version, including query
vectors. No provider runs in HydraDB. Model identity is a caller contract; the
node can verify the declared ID, dimensions and vector values, not their origin.

## Server-side TypeScript

With Node.js 24+, import `ContextClient`, `memoryWorkflow` or `knowledgeWorkflow`
from `quickstart.ts`. After verifying a subject and getting app approval for a
memory write, call `put`, `recall` from a new client session using the same
verified credential, `put` to correct, and `forget` to delete. Separately, the
publisher stages a document and promotes it; a normal project subject searches
for evidence. The client requires HTTPS and rejects redirects. For an isolated
literal-loopback fixture, pass `{ allowLoopbackHttp: true }` explicitly (or set
`HYDRADB_ALLOW_LOOPBACK_HTTP=true` for the CLI). No automatic transcript capture
or agent runtime is involved.

To run the example as a CLI, set `HYDRADB_URL`, `HYDRADB_SUBJECT_TOKEN`, and
`HYDRADB_PUBLISHER_TOKEN` in the server-side environment, then run:

```bash
node examples/agent-context/quickstart.ts input.json
```

Provide an input JSON object with `model`, `query_embedding`, `memory`
(`key`, `text`, `correction`, `source`, `embedding`, `corrected_embedding`), and
`document` (`source_id`, `product_version`, `revision`, `source_uri`, `chunks`,
each with `excerpt` and `embedding`). Use a dedicated memory key (the example
deletes it) and a new document source for a first publication.

## HTTP contract

| Method and path | Behavior |
| --- | --- |
| `PUT /v1/memories/{key}` | Replace the full private fact: `text`, `source`, `model`, `embedding`, optional `expires_at_ms` (UTC Unix milliseconds). |
| `DELETE /v1/memories/{key}` | Forget the fact; deleting an absent key succeeds. |
| `POST /v1/memories:recall` | Exact cosine over the caller's unexpired private facts. Fields: `model`, `embedding`, `top_k`. |
| `POST /v1/knowledge/ingest` | Stage immutable `source_id` + `revision` within `product_version`, with `source_uri`, `model`, and ordered `chunks` of `{excerpt, embedding}`. An identical retry succeeds; a different payload at that identity conflicts. |
| `POST /v1/knowledge/publish` | Activate `source_id` + `revision` within `product_version` if `expected_active` matches (`null` or omitted for first publication). Retrying an already-active revision succeeds. A superseded revision cannot be reactivated; stage a new revision for rollback. |
| `POST /v1/knowledge/search` | Exact cosine over published chunks in the caller's project and explicit `product_version`. Also takes `model`, `embedding`, and `top_k`. Returns excerpts with source ID, source URI, version, revision and zero-based chunk ordinal. |

Mutations return `204` after durability (or for a no-op). Search returns `200`
with `{ "results": [...] }`; no candidates is a successful empty list. Scores are
finite cosine similarities in `[-1, 1]`, not confidence scores. Ties sort by
ascending storage key (memory key or `source_id/` plus padded chunk ordinal). No API
returns stored vectors. Stage and publish require the publisher capability;
that credential still only sees its own private memory.

Use volume-appropriate cells and route to the cell's current writer. Reads
use a single durable writer snapshot, not a follower with unknown lag. If the
node cannot serve the current writer snapshot, the request fails rather than
silently falling back. A recall concurrent with a correction or deletion can
observe the preceding snapshot; requests started after a successful mutation
see its effects. Publish changes the active header and all active chunks in
one SlateDB transaction; an unsuccessful compare-and-publish leaves the
previous revision visible. Expired and staged records are not candidates.
Expiry controls visibility, not physical erasure; staged/superseded records
are retained. SlateDB snapshots/WAL/compaction govern physical retention.

Limits: 1–4,096 dimensions; 1–32 results requested; 64 chunks per revision;
4 KiB of text and 2 KiB of source bytes per item; 1 MiB HTTP bodies; 64 KiB
serialized search responses. Search visits at most 8,192 records / 128 MiB
of logical key/value bytes and scores at most 4,096 eligible candidates. Caps
include existing data, so a scope can grow past the exact-search envelope.
The node rejects an over-limit search rather than returning a truncated
ranking. Allow at most eight in-flight context requests per node. The server
has a two-second search deadline and ten-second mutation deadline, including
body handling. If a mutation times out after commit submission, its outcome
may be unknown; retry the same idempotent mutation or reconcile it first.

Missing/invalid credentials return `401`; missing publisher permission returns
`403`; revision/binding conflicts return `409`; invalid or oversized input
returns `400`, `413` or `422`; eligible-candidate, scan, and response limits
return `422` with distinct error codes. Capacity, unavailable writer, or an
expiry crossing during search can return `503`; a deadline returns `504`.

## Verify locally

After following the repository's native-library instructions, Ubuntu also needs
the pinned LAGraph archive (Homebrew bundles it with SuiteSparse):

```bash
bash scripts/install_lagraph.sh "$HOME/.local/hydradb-lagraph"
export LAGRAPH_LIB_DIR="$HOME/.local/hydradb-lagraph/lib"
```

```bash
just native-check
just test-agent-context
just bench-agent-context
```

The test recipe creates an isolated local SlateDB object store, generates
temporary credentials, boots the real HTTP server, exercises both quickstart
workflows, restarts the node, and cleans up. Embeddings in the test/benchmark
are fixtures only. The benchmark builds an optimized node and reports
end-to-end latency and failure counts at 384 and 1,536 dimensions, top-10,
and 1, 4, and 8 concurrent clients, using the real ingest/publish/search path
and warm local storage. The memory runs use the same scoring path and a
512-fact private scope. These measurements are not an S3 or multi-node SLO.
