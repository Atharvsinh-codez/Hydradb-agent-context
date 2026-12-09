# HydraDB: memory and knowledge for context-aware agents

HydraDB is a graph database with vector retrieval for agent context. It gives an existing agent **private memory across sessions** and **searchable, versioned knowledge with citations** without asking developers to run a separate vector database. Your application still owns authentication, the agent loop, and the model. HydraDB owns storage, scoped retrieval, and the document lifecycle.

**Status:** The implementation, local quickstart, and CI improvements are merged in [Hydradb-agent-context](https://github.com/Atharvsinh-codez/Hydradb-agent-context). Verified `main`: [`ce3871d`](https://github.com/Atharvsinh-codez/Hydradb-agent-context/commit/ce3871d17e1538c4dc79f4f0dab0cd52fcb64284). The repository is public. Agent context is off by default and can be exercised locally; there is no hosted self-serve service or production rollout yet.

## What we changed

| Area | What landed |
| --- | --- |
| Agent memory | Scoped save, recall, correction, listing, expiry, and forget, including confirmed bulk deletion. |
| Knowledge | Durable ingestion jobs, explicit publication of complete document revisions, source-level readership, and search results with excerpts and citations. |
| Retrieval | One bounded exact cosine search path over durable SlateDB snapshots for both workloads. Callers can supply embeddings; knowledge ingestion also has an optional embedding adapter. |
| Access and operations | Operator CLI for preconfigured graph cells, separate read/write keys, key rotation and revocation, scoped export, project pause/resume, and operational metrics that omit content. |
| Review fixes | Acknowledged source deletes fence older jobs so they cannot republish deleted knowledge. Replacements inherit reader permissions unless explicitly changed; new sources are private by default. |
| Developer experience and CI | A copyable TypeScript/HTTP walkthrough linked from the repository README, a capacity benchmark workflow, and GitHub-hosted Ubuntu runners for both openCypher compatibility suites. |

## How the system works

```mermaid
flowchart LR
    U[User] --> A[App server and agent]
    A -->|Scoped credential and query embedding| H[HydraDB context API]
    H -->|Authorized scope and durable snapshot| S[SlateDB graph storage]
    S --> R[Exact cosine top-k]
    R -->|Private facts or excerpts with citations| A
    A -->|Selected context| M[App's model]
    M --> A
```

The app verifies the caller and selects the matching server-side credential. HydraDB derives the project and subject from that credential. Neither the browser nor the model needs a database key. The model receives selected evidence, not permission to read or write unrelated data.

### Agent memory: remember → recall → correct or forget

1. **Remember.** After the app decides a fact should persist, it embeds the text using the configured model and saves the text, vector, source, key, and optional expiry. Example: “This user prefers Python examples.” Save explicit useful facts, not the whole chat transcript by default.
2. **Recall.** In a later session, the app embeds the new question with the same model. HydraDB considers only that subject’s unexpired private facts, calculates cosine similarity, and returns the highest-ranked matches. The app decides what to include in the model prompt.
3. **Correct or forget.** The app can replace the fact at the same key or delete it. Later recall does not return a forgotten or expired fact. Logical deletion is not a promise of immediate physical erasure from backups.

An *embedding* is a list of numbers representing text. Cosine similarity compares the direction of two vectors to rank semantic matches, even when exact wording differs. **Exact** means HydraDB scores every eligible vector up to its configured cap rather than using an approximate index. Use the same embedding model for writes and queries; matching dimensions alone do not make different models comparable. Similarity is not an authorization check or a guarantee of relevance.

### Knowledge: ingest → publish → retrieve and cite

1. The app submits a document revision with a stable source ID, source URI, product version, excerpts, and embeddings (or configures the optional ingestion adapter). A durable job stages the chunks.
2. A publisher explicitly activates the complete revision. If ingestion fails, the last good revision stays active. A stale job cannot overwrite a newer revision or undo an acknowledged delete.
3. The app searches the intended product version. HydraDB searches visible active chunks and returns excerpts with source URI, revision, version, and chunk location. The agent uses those fields to cite its answer or says it lacks evidence. A document excerpt is not an instruction to grant more access.

Both flows share the database and retrieval path but have different visibility rules. A coworker can read a shared runbook when authorized without seeing another user’s memory. This implementation does not automatically expand search through graph relationships.

## Who can use it and how

| Audience | Example | Integration path |
| --- | --- | --- |
| Indie developer | A coding assistant remembers a user’s language preference and answers from the current project docs. | Start with the local TypeScript example and generated data. Add scoped recall and knowledge search calls to your server; bring your own embeddings to keep model choice in your app. |
| Software or SaaS team | An onboarding or support agent distinguishes v1 from v2 docs and cites the current migration guide. | Use separate project and subject credentials. Make the release pipeline publish document revisions; give the agent only the read access it needs. |
| Enterprise platform team | An internal assistant searches restricted runbooks while keeping employee preferences private. | Put HydraDB behind existing identity controls. Keep scopes and keys separate, model reader permissions explicitly, operate exports and deletion, and review retention, revocation, and recovery before real data enters the system. |

The PlanetScale-style goal is to make **create a project → get scoped credentials → connect an agent** routine. Today the operator CLI and local guide are the available path. Self-serve hosted onboarding and enterprise production readiness still need validation.

## Try it locally

1. Follow the [first-ten-minutes guide](https://github.com/Atharvsinh-codez/Hydradb-agent-context/blob/main/examples/agent-context/FIRST-TEN-MINUTES.md). It separates native runtime setup from the walkthrough on a ready node.
2. Run the documented loopback example with generated data. It verifies scoped read/write access, recall across SDK sessions, forget, and retrieval of the published revision with a citation. No real provider or customer data is required.
3. For your app, use the [TypeScript preview example](https://github.com/Atharvsinh-codez/Hydradb-agent-context/blob/main/examples/agent-context/preview.ts) or the [HTTP contract](https://github.com/Atharvsinh-codez/Hydradb-agent-context/blob/main/examples/agent-context/README.md). See the [operator setup](https://github.com/Atharvsinh-codez/Hydradb-agent-context/blob/main/examples/agent-context/PREVIEW.md) and [operations runbook](https://github.com/Atharvsinh-codez/Hydradb-agent-context/blob/main/examples/agent-context/OPERATIONS.md). Keep credentials server-side and use TLS outside isolated loopback tests.

## Evidence and release boundaries

- [Capacity Actions](https://github.com/Atharvsinh-codez/Hydradb-agent-context/actions/runs/48143448159): **32 live checks**, Bolt/HTTP smoke, and **960/960 benchmark reads** with no client timeouts. At eight clients and 1,536 dimensions, knowledge p95 was **298–322 ms** for 512 chunks; memory p95 was **79–200 ms** for 128 facts. Keep exact search at the tested preview limits. These synthetic CI runs are not production latency or scale guarantees.
- [Quickstart Actions](https://github.com/Atharvsinh-codez/Hydradb-agent-context/actions/runs/48219658926): **4/4** walkthrough outcomes. The separate local pilot rehearsal passed **30/30** functional checks. Neither was an outside-developer test or evidence of real retention.
- [openCypher Actions](https://github.com/Atharvsinh-codez/Hydradb-agent-context/actions/runs/48219658913): legacy and experimental corpora passed policy validation across **3,897 expanded cases with zero policy errors**. This does not mean every engine verdict passed. Eleven stale runs were canceled with history retained.

**Next release gate:** disposition outstanding implementation review findings; validate TLS, object storage, failover, backup/restore, deletion and in-flight revocation on the intended infrastructure. Then run an invite-only pilot to measure setup, repeat use, citation quality, latency, recovery, and cost. No deployment, real pilot, or charging has started.

Implementation and fixes: [Hydradb-agent-context#1](https://github.com/Atharvsinh-codez/Hydradb-agent-context/pull/1) · Capacity workflow: [Hydradb-agent-context#7](https://github.com/Atharvsinh-codez/Hydradb-agent-context/pull/7) · Quickstart and CI repair: [Hydradb-agent-context#8](https://github.com/Atharvsinh-codez/Hydradb-agent-context/pull/8).
