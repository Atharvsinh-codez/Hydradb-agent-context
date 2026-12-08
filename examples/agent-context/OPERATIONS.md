# Agent-context operations

This runbook is for the single-node local verification path. Do not infer
production SLOs, retention guarantees, or a safe cloud rollout from it.

## Export and deletion

The preview SDK's `export`, `forgetAll`, and `deleteSource` methods use
separate read/write credentials. They never accept a caller-supplied owner or
project selector:

| Method | Request and visibility |
| --- | --- |
| `POST /v1/context/export` | Read key, `{ "kind":"memory", "after":null }`. Exports one unexpired fact owned by the verified subject. |
| `POST /v1/context/export` | Read key, `{ "kind":"knowledge", "product_version":"v1", "source_id":"guide", "after":null }`. Exports one caller-visible, active published chunk. Staged/old revisions and other subjects' private content are not exported. Publisher write privileges do not bypass read visibility. |
| `DELETE /v1/memories` | Write key, `{ "confirm":true }`. Atomically removes this owner's current and expired facts. Returns the number deleted; repeating it returns zero. |
| `DELETE /v1/knowledge/sources/{product_version}/{source_id}` | Publisher write key. Removes the active chunk set in that project and leaves a tombstone so older jobs cannot republish it. |

An export page is `{record, next_after}`. Pass `next_after` back as `after`;
`record:null` and `next_after:null` mark the end. Its vector is `f64be_hex`:
16 lower-case hex characters per big-endian IEEE-754 binary64 value. The SDK's
`decodeExportVector` decodes it. A knowledge continuation includes revision
and chunk ordinal. If the still-visible revision changed, restart its export
on `409 export_revision_changed`; if it is now invisible, the page is empty.
Pages are individual snapshots, not a cross-request point-in-time export.
Quiesce application writes for a consistent multi-page owner export. Treat
all exports as sensitive app data. They do not include keys, job payloads,
tombstones, revisions no longer visible, or restore receipts.

Deletion is a visibility and active-state guarantee, not immediate physical
erasure. SlateDB WAL, snapshots, backups, and retained jobs/staged revisions
can retain material. Before customer use, document the physical retention
window, backup expiration, access/audit controls, and how operators fulfill
legal deletion. Do not tell customers data is physically destroyed on `204`.

## Context-only canary and rollback

1. Use private, backed-up operator state and preconfigured project cells.
   Leave unapproved projects uninvited or `pause` them before traffic.
2. Resume the selected canary project only. Run both workflows, then check
   admission, outcome histograms, and the freshness/provider counters below.
3. On a failed isolation, freshness, or latency gate, pause the affected
   project. This atomically reloads auth policy without restarting graph
   traffic or other projects:

   ```bash
   node examples/agent-context/operator.ts "$MANIFEST" "$GUARDS" pause PROJECT
   node examples/agent-context/operator.ts "$MANIFEST" "$GUARDS" resume PROJECT
   ```

   A paused project's context routes return `503 context_project_paused`;
   invalid credentials still return `401`. Pause and credential revocation
   stop new admission and fence successful in-flight responses, but do not
   form a hard cutoff for already admitted mutations or provider calls.
   Work authorized before the policy update can still take effect even
   if its response is withheld. For a side-effect-free maintenance window,
   isolate ingress first and drain admitted work before relying on a policy
   change. Pause all projects if the problem appears shared.
   Do not point an older preview binary at the current receipt files or
   roll the ledger backward to make a binary rollback appear healthy.

## Signals and alerts

Scrape the existing **internal** node admin `/metrics`. Context signal names
and labels are fixed; there are no project, user, source, payload, vector, or
credential labels. There is no new public metrics route.

| Signal | Operator use |
| --- | --- |
| `graph_context_requests_total{operation,outcome}` | Compare `ok`, `busy`, `limit`, `paused`, `stale`, `provider`, `unavailable`, and `timeout`. Provider `502` is not a successful empty search. |
| `graph_context_request_seconds` | Histogram of whole HTTP responses by operation, including errors. Inspect outcomes and app success latency together. |
| `graph_context_in_flight` | Admitted context operations on this node, capped at eight. |
| `graph_context_freshness_events_total{event}` | `guard_unavailable`, `snapshot_mismatch`, `intent_recovered`, and `read_retry`. The node retries up to three times within the request deadline when a snapshot or visibility fence changes. A successful metadata-only mutation does not invalidate an already verified vector snapshot. |

Starting alert expressions, **not installed or tuned in staging**:

```promql
sum(increase(graph_context_freshness_events_total{event="guard_unavailable"}[5m])) > 0
```

```promql
sum(increase(graph_context_requests_total{outcome=~"stale|unavailable|provider|timeout|busy"}[5m]))
  / clamp_min(sum(increase(graph_context_requests_total[5m])), 1) > 0.05
```

```promql
histogram_quantile(0.95,
  sum by (le, operation) (rate(graph_context_request_seconds_bucket{operation=~"memory_recall|knowledge_search"}[5m])))
  > 0.5
```

Treat any sustained stale/restore refusal or guard failure as an isolation
incident: keep the project paused, preserve current receipts, auth rules,
target location and time, and investigate before admitting traffic. Do not
log payloads or credentials in an incident. For provider failures, leave
the last good revision active and retry the same job within its attempt
budget; BYO remains independent. For busy/limit errors, lower caller
concurrency or the eligible collection size; use bounded retries with
jitter, not an automatic retry on invalid input. Mixed writes can cause
intentional `503` retries when the visible memory or published revision
changes during a read. Track that rate separately from latency over
successful requests.

## Restore decision

1. Pause the project and preserve the current manifest and receipt
   directory **outside** the graph store. Validate their own backup and
   permissions separately; never restore earlier versions just because
   they match a graph backup.
2. Restore onto an isolated node with the intended WAL and object data.
   The current durable writer must match the confirmed receipt before it
   can serve a context snapshot. If it does not, keep it offline and
   recover graph data/WAL through the confirmed write, not around the
   guard. A committed but unconfirmed intent can be reconciled on the next
   checked write; an operator must not edit the receipt to force a match.
3. Keep customer ingress isolated independently of the project pause. On the
   isolated restored node only, allow the scoped probes on the restored
   project; a `503 context_project_paused` is not a restore check. Require a
   successful read of known retained data, no returned forgotten memory or
   deleted sources, rejection of old credentials, and unaffected graph
   traffic. Resume customer ingress only after those checks pass.

Local drills use a real older and current store copy plus the unchanged
current receipt and credential files. A rejected old store measures safe
refusal, not recoverable loss or a production RPO. Reopening a current
local copy does not measure copying backups, remote restore, or failover.

## Release gates

`just test-agent-context-ops` covers live export/delete, admission saturation,
provider failure, canary pause/resume with another project and graph HTTP,
content-free metrics, and stale/current restore. `just bench-agent-context-mixed`
reports successful latency and intentional freshness refusals under mixed
ingest/delete/retrieval, within the same 512-chunk/128-memory/1,536-dimension
preview cap. See [context.md](../../context.md) for observed results.

Before any release: independent review, remote CI, the intended object
store/TLS/single-region failover and restore drill, verified provider
data-use and costs, real pilot use and retrieval quality, support/on-call and
retention review, and a named production release owner's signoff. Those
gates were not run by the local harness. No external preview or activation.
