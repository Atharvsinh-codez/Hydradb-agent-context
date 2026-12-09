# Private preview: local operator path

New to the preview? Start with the [local first-ten-minutes exercise](FIRST-TEN-MINUTES.md)
to boot an empty node, invite a developer, and try private memory and knowledge.

For export/delete, canary controls, monitoring, and restore procedures, see
the [agent-context operations runbook](OPERATIONS.md).

The preview is a single-node implementation to verify locally before
onboarding customers. It keeps the Phase 1 and graph paths unchanged when not
enabled. Use a new named project in a preconfigured graph cell; provisioning
does not allocate infrastructure. Keep one project per cell and use a clean
context namespace: importing Phase 1 context data is not supported.

## Invite one developer

On the server, use a dedicated private operator directory. The operator
console creates the allowlist and freshness state. The bundle contains two
credentials and must stay on the app server, not in a browser or repository.
Run the operator with the same runtime configuration as the target node,
including its configured cells, and set `HYDRADB_GRAPH_NODE` to that build
of `graph-node`. The operator uses its local manifest checker before
replacing the live file or writing a credential bundle.

```bash
node examples/agent-context/operator.ts "$MANIFEST" "$GUARDS" init
node examples/agent-context/operator.ts "$MANIFEST" "$GUARDS" invite pilot cell-0 my-model 1536 alice "$BUNDLE" publisher
```

Set `GRAPH_AGENT_CONTEXT=true`, `GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE` to the
manifest path, and `GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR` to the guard
directory. Use `$GUARDS` on durable local storage **outside the graph backup
or restore target**. Only one process may use it. The credentials file must
also survive graph restores independently. A trusted operator can add a
subject with `grant PROJECT SUBJECT BUNDLE [publisher]`, replace the subject's
two keys with `rotate PROJECT SUBJECT NEW_BUNDLE` (preserving the publisher
role), or `revoke PROJECT SUBJECT`. A revoked subject ID stays reserved in
that project; it cannot be granted to a different identity. Rotate to replace
keys for the same active subject. Do not roll back or remove retired IDs
from the manifest. Before upgrading an old manifest, the operator must
populate `subject_ids` from the complete active and retired identity
inventory; do not guess it from the remaining keys. Every request uses
the current manifest and successful responses recheck it. Changes do not
require restarting the node. If an operation returns an error after writing
a bundle, do not distribute it until the operator verifies that the invite
or rotate succeeded. Never initialize an existing project with a new guard
file.

When the app has authenticated the user, select their server-side credential
bundle. `read` grants search/list/recall and own job status. `write` grants
memory mutations for that subject, and only publishers can submit/run/publish
knowledge revisions or delete sources. The public HTTP listener accepts
neither a scope asserted by the app nor a legacy graph token for preview
authorization. Use TLS outside isolated loopback tests.

Run the preview SDK example with Node 24 after setting `HYDRADB_URL`:

```bash
node examples/agent-context/preview.ts "$BUNDLE" input.json
```

The SDK requires HTTPS and does not follow redirects. For literal loopback
HTTP in an isolated fixture only, explicitly set `HYDRADB_ALLOW_LOOPBACK_HTTP=true`
for the CLI or pass `{ allowLoopbackHttp: true }` to the client constructor.

Supply `memory` (`key`, `text`, `source`, `embedding`), `job_id`, `document`
(`source_id`, `product_version`, `revision`, `expected_active`, `source_uri`,
optional `readers` or `sharing: "project"`, and `chunks` containing `excerpt`
and optional `embedding`), and `query_embedding`. `expected_active` is `null` the first
time. The example changes/deletes only its specified memory key and stages
and publishes that document revision. Use application-approved facts, and
never capture a transcript automatically.

## Jobs and owner controls

| Method and path | Behavior |
| --- | --- |
| `GET /v1/memories?after=KEY&limit=8` | List unexpired owner facts in key order; continue with `next_after`. No vectors. |
| `PUT /v1/knowledge/jobs/{id}` | Persist a job, with an immutable payload and the current source revision fence. Repeat the identical request to retry submission. |
| `GET /v1/knowledge/jobs/{id}` | With the submitting subject's read key, get status and attempt count without seeing raw excerpts or vectors. |
| `POST /v1/knowledge/jobs/{id}/run` | Claim and process a job, then persist `staged` or a retryable outcome. The app drives this endpoint; no worker or background scheduler is required. An abandoned claim can be retried after 15 seconds. |
| `POST /v1/knowledge/publish` | Use the existing compare-and-publish API; the job's recorded revision fence must also still match. |
| `DELETE /v1/knowledge/sources/{product_version}/{source_id}` | Remove active chunks and advance the persisted source generation, even if there are no active chunks. All earlier pending or staged work is fenced. |

Memory uses the Phase 1 put/correction, recall, and forget routes, with owner
listing and a cap of 128 stored slots per subject. A new fact reclaims an
expired slot if the owner is at the cap; list and recall never return expired
facts. A new source is private to its submitting subject unless the
publisher specifies a reader list or explicitly selects `sharing: "project"`.
An omitted policy on a replacement inherits the source's policy, including
across deletes. The publisher can change readers explicitly on a fresh
revision; an empty reader list grants no access. An acknowledged delete
is a renewed cancellation, so coordinate retries before accepting replacement
jobs. Job status and staged source text are not search data. An obsolete job or a
failed staging/publish leaves the active version intact; do not retry a stale
revision fence with a different expected value. Create a new job and
revision for intentional replacement after deletion. Pre-generation jobs
and stages cannot be published after upgrading; submit fresh jobs and
revisions. Review access policies already stored by an older build before
any external activation.

Deletion controls what this API can return; it is not immediate physical
erasure. Retained jobs, staged revisions and SlateDB's backups/compaction
need a separately reviewed retention policy before admitting customers.

## Embedding data-use boundary

By default the adapter is disabled and all chunks require caller vectors.
For the optional OpenAI-compatible embeddings adapter, initialize the
manifest with `init ENDPOINT [TOKEN_FILE]`; changing the adapter requires a
restart. `ENDPOINT` must be HTTPS or a literal loopback HTTP endpoint for
tests. Only the per-job chunk excerpts, declared model and dimension are
sent to the configured endpoint; the adapter never sends memory, query
text, user/project identifiers or source URIs. Caller-provided vectors
bypass it entirely; memory and query APIs always use caller vectors. Mix
neither mode within a document. Verify the provider's own retention and
training policy before enabling it with real material. No real provider
or account is used in the local fixture.

At most three run attempts per job, 128 retained jobs per project, and
512 embedding chunks (including failed/ambiguous reservations) per project
are allowed; there is no automatic budget reset. Each excerpt is at most
4 KiB. These limits bound submitted input, not a dollar estimate or provider
billing guarantee. Provider calls time out after three seconds, do not
follow redirects, and reject malformed embeddings. Provider failure leaves
the old published revision visible. Routine errors contain codes, not
credential tokens, request payloads or upstream response bodies.

## Freshness, restore, and local gate

Every confirmed context mutation advances an independent per-project
receipt. A read must use the current durable writer snapshot and match the
receipt before scanning. Before responding, it rechecks writer ownership,
credentials and the visibility fence for the workload. Loss of the guard,
mismatch with a restored store, or loss of writer authority fails closed,
not back to a follower. The receipt journal saves intent before committing and
confirmation before responding. An unconfirmed intent whose marker is
already durable is reconciled at the next write; reads may return `503`
until then. These files and the current credential manifest are sensitive
operational state. Do not roll them back with an older graph store. Restore
current graph data or replay to the confirmed marker; never overwrite a
mismatch with an empty guard to make readiness green.

Preview limits are 1,536 dimensions, 512 active chunks per product version,
128 memory slots per subject, eight admitted requests, and the Phase 1
response/deadline limits. On the isolated local path, the benchmark requires
all requests to succeed and p95 below 500 ms at those capacities; it is not
a remote-store SLO. The benchmark measures caller-vector retrieval, not
real provider latency. `just test-agent-context-preview` runs the invite
console, both clean-project SDK loops, a loopback provider double, and a
real old-store restore with the live credentials and guard files left
outside the restore. `just bench-agent-context-preview` uses the release
binary and refuses publication above the preview chunk cap. See the
[native dependencies](README.md#verify-locally) before running either recipe.
