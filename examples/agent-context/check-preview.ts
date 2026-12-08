import assert from "node:assert/strict";
import { spawn, execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { access, cp, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer as httpServer } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { ContextClient, ContextHttpError } from "./quickstart.ts";
import { type Bundle, decodeExportVector, PreviewClient, type PreviewDocument } from "./preview.ts";

const binary = process.env.GRAPH_CONTEXT_NODE;
assert(binary, "Run the just recipe or set GRAPH_CONTEXT_NODE");
const mode = process.argv[2];
const root = await mkdtemp(join(tmpdir(), "hydradb-preview-"));
const manifest = join(root, "principals.json");
const guards = join(root, "guard");
const store = join(root, "data");
const cache = join(root, "cache");
await mkdir(store);
await writeFile(join(root, "graph-token"), randomBytes(36).toString("base64url"), { mode: 0o600 });

let providerMode: "ok" | "fail" | "invalid" | "held" = "ok";
let providerCalls = 0;
let providerChunks = 0;
const held: (() => void)[] = [];
const provider = httpServer(async (req, res) => {
  assert.equal(req.url, "/embeddings");
  assert.equal(req.method, "POST");
  const parts: Buffer[] = [];
  for await (const part of req) parts.push(part);
  const body = JSON.parse(Buffer.concat(parts).toString());
  assert.equal(body.model, "fixture-v1");
  assert(["3", "1536"].includes(String(body.dimensions)));
  assert.equal(body.encoding_format, "float");
  assert(body.input.every((text: string) => text.startsWith("fixture")));
  const mode = providerMode;
  providerCalls++;
  providerChunks += body.input.length;
  if (mode === "held") await new Promise<void>(resolve => { held.push(resolve); });
  res.setHeader("Content-Type", "application/json");
  if (mode === "fail") {
    res.writeHead(503).end('{"error":"fixture outage"}');
  } else {
    const dimension = mode === "invalid" ? 1 : body.dimensions;
    res.end(JSON.stringify({ data: body.input.map((_: string, index: number) => ({
      index,
      embedding: Array.from({ length: dimension }, (_, i) => Number(i === 0)),
    })).reverse() }));
  }
});
provider.listen(0, "127.0.0.1");
await once(provider, "listening");
const providerAddress = provider.address();
assert(providerAddress && typeof providerAddress !== "string");

async function freePorts() {
  const servers = Array.from({ length: 3 }, () => createServer().listen(0, "127.0.0.1"));
  await Promise.all(servers.map(server => once(server, "listening")));
  const ports = servers.map(server => {
    const address = server.address();
    assert(address && typeof address !== "string");
    return address.port;
  });
  await Promise.all(servers.map(server => new Promise(resolve => server.close(resolve))));
  return ports;
}

const [http, bolt, admin] = await freePorts();
const url = `http://127.0.0.1:${http}`;
const loopback = { allowLoopbackHttp: true };
const client = (bundle: Bundle) => new PreviewClient(url, bundle, loopback);
const readMetrics = async () => (await fetch(`http://127.0.0.1:${admin}/metrics`)).text();
const exec = promisify(execFile);
const nodeEnv = {
  PATH: process.env.PATH, HOME: process.env.HOME, RUST_MIN_STACK: "33554432", RUST_LOG: "warn",
  CLOUD_PROVIDER: "local", LOCAL_PATH: store, GRAPH_NAMESPACE: "preview-fixture", GRAPH_ID: "default",
  GRAPH_CELLS: "cell-0,cell-1", GRAPH_CELL_ID: "cell-0", GRAPH_DATA_PATH: "graph-data",
  GRAPH_ALLOW_PLAINTEXT: "true", GRAPH_USAGE_REPORT_ENABLED: "false", GRAPH_AUTH_TOKEN_FILE: join(root, "graph-token"),
  GRAPH_DATA_CACHE_BYTES: "67108864", GRAPH_DATA_CACHE_DIR: cache,
  GRAPH_NODE_ID: "node-0", GRAPH_BOLT_NODE_ADDRESSES: `node-0=127.0.0.1:${bolt}`, GRAPH_BOLT_ADDR: `127.0.0.1:${bolt}`,
  GRAPH_ADVERTISED_BOLT_ADDR: `127.0.0.1:${bolt}`, GRAPH_HTTP_ADDR: `127.0.0.1:${http}`, GRAPH_ADMIN_ADDR: `127.0.0.1:${admin}`,
  GRAPH_AGENT_CONTEXT: "true", GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE: manifest, GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR: guards,
};
const operator = (...args: string[]) => exec(process.execPath, ["examples/agent-context/operator.ts", manifest, guards, ...args], {
  env: { ...nodeEnv, HYDRADB_GRAPH_NODE: binary },
});
const credential = async (name: string): Promise<Bundle> => JSON.parse(await readFile(join(root, `${name}.json`), "utf8"));
const invite = (project: string, cell: string, dimension: number, subject: string, name: string) =>
  operator("invite", project, cell, "fixture-v1", String(dimension), subject, join(root, `${name}.json`), "publisher");
let stop: (() => Promise<void>) | undefined;
let log = "";

async function start() {
  await mkdir(cache, { recursive: true });
  const child = spawn(binary!, [], {
    stdio: ["ignore", "pipe", "pipe"],
    env: nodeEnv,
  });
  log = "";
  const append = (data: Buffer) => { log = (log + String(data)).slice(-8000); };
  child.stderr.on("data", append);
  child.stdout.on("data", append);
  const exited = once(child, "exit");
  stop = async () => {
    if (child.exitCode === null) child.kill("SIGTERM");
    const killer = setTimeout(() => child.kill("SIGKILL"), 12000);
    try {
      const [code] = await exited;
      assert.equal(code, 0, "graph-node must exit cleanly");
    } finally {
      clearTimeout(killer);
      stop = undefined;
    }
  };
  for (let i = 0; i < 120; i++) {
    if (child.exitCode !== null) throw new Error(`graph-node exited ${child.exitCode}`);
    try {
      if ((await fetch(`http://127.0.0.1:${admin}/readyz`, { signal: AbortSignal.timeout(450) })).ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error("graph-node did not become ready");
}

async function restart() {
  await stop!();
  await rm(cache, { recursive: true });
  await start();
}

async function fails(request: Promise<unknown>, status: number, code?: string) {
  await assert.rejects(request, (error: unknown) =>
    error instanceof ContextHttpError && error.status === status && (code === undefined || code === error.code),
  );
}

const vector = (dimension: number) => Array.from({ length: dimension }, (_, i) => Number(i === 0));
const vector3 = vector(3);
const fact = (text: string, embedding = vector3) => ({ text, source: "fixture-user-approved", embedding });
const document = (revision: string, expected_active: string | null, embedding?: number[]): PreviewDocument => ({
  source_id: "guide", product_version: "v1", revision, expected_active, source_uri: "https://example.org/guide",
  chunks: [{ excerpt: `fixture passage ${revision}`, embedding }],
});
async function publish(client: PreviewClient, doc: PreviewDocument) {
  const { source_id, product_version, revision, expected_active } = doc;
  await client.writer.publish({ source_id, product_version, revision, expected_active });
}
async function ingest(client: PreviewClient, id: string, doc: PreviewDocument) {
  await client.submit(id, doc);
  await client.run(id);
  await publish(client, doc);
}

let checks = 0;
async function check(name: string, run: () => Promise<void>) {
  await run();
  console.log(`ok ${++checks} - ${name}`);
}

async function correct() {
  await start();
  await check("empty boot and console invitations; developer quickstart runs both workflows in two clean projects", async () => {
    assert.equal((await fetch(`${url}/v1/memories`)).status, 401);
    await invite("alpha", "cell-0", 3, "alice", "alpha");
    await invite("beta", "cell-1", 3, "alice", "beta");
    for (const [name, id] of [["alpha", "r1-alpha"], ["beta", "r1-beta"]]) {
      const input = {
        memory: { key: "quickstart", ...fact(`fixture memory ${name}`) },
        job_id: "quickstart", document: document(id, null, vector3), query_embedding: vector3,
      };
      const inputPath = join(root, `${name}-input.json`);
      await writeFile(inputPath, JSON.stringify(input));
      const { stdout } = await exec(process.execPath, ["examples/agent-context/preview.ts", join(root, `${name}.json`), inputPath], {
        env: { ...process.env, HYDRADB_URL: url, HYDRADB_ALLOW_LOOPBACK_HTTP: "true" },
      });
      const result = JSON.parse(stdout);
      assert.equal(result.recalled.results[0].text, `fixture memory ${name}`);
      assert.deepEqual(result.forgotten.results, []);
      assert.equal(result.knowledge.results[0].revision, id);
    }
    assert.equal(providerCalls, 0, "BYO must never call the adapter");
  });
  let alpha = client(await credential("alpha"));
  const original = alpha;
  const beta = client(await credential("beta"));
  await operator("grant", "alpha", "bob", join(root, "bob.json"));
  const bob = client(await credential("bob"));
  await check("operator validates cell inventory before changing the live manifest and SDK requires explicit loopback", async () => {
    const before = await readFile(manifest);
    await assert.rejects(invite("outside", "outside-inventory", 3, "alice", "outside"), /Graph node rejected the proposed manifest/);
    assert.deepEqual(await readFile(manifest), before);
    await assert.rejects(access(join(root, "outside.json")), { code: "ENOENT" });
    await assert.rejects(access(join(guards, "outside.json")), { code: "ENOENT" });
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage r1-alpha");
    assert.equal((await beta.reader.search("v1", vector3)).results[0].text, "fixture passage r1-beta");
    assert.throws(() => new ContextClient(url, "unusable-fixture", "fixture-v1"), /requires HTTPS/);
    assert.throws(() => new ContextClient("http://example.invalid", "unusable-fixture", "fixture-v1", loopback), /requires HTTPS/);
  });
  await check("replacement inherits the source ACL unless project sharing is explicitly selected", async () => {
    const policy = { ...document("first", null, vector3), product_version: "policy" };
    await ingest(alpha, "policy-first", policy);
    const exportSource = { kind: "knowledge", product_version: "policy", source_id: "guide" } as const;
    assert.equal((await alpha.export(exportSource)).record?.text, "fixture passage first");
    assert.equal((await bob.export(exportSource)).record, null);
    const replaced = { ...document("replacement", "first", vector3), product_version: "policy" };
    await ingest(alpha, "policy-replacement", replaced);
    assert.deepEqual((await bob.reader.search("policy", vector3)).results, []);
    assert.equal((await bob.export(exportSource)).record, null);
    const shared = { ...document("shared", "replacement", vector3), product_version: "policy", sharing: "project" as const };
    await fails(alpha.submit("policy-unambiguous", { ...shared, readers: ["alice"] }), 400, "ambiguous_source_policy");
    await ingest(alpha, "policy-shared", shared);
    assert.equal((await bob.export(exportSource)).record?.text, "fixture passage shared");
  });
  await check("a delete advances the source generation for all outstanding work, including across restart", async () => {
    const version = "delete-generation";
    await alpha.deleteSource(version, "guide");
    const staged = { ...document("staged", null, vector3), product_version: version };
    const pending = { ...document("pending", null, vector3), product_version: version };
    await alpha.submit("generation-staged", staged);
    await alpha.run("generation-staged");
    await alpha.submit("generation-pending", pending);
    await alpha.deleteSource(version, "guide");
    await restart();
    await fails(alpha.run("generation-pending"), 409, "job_obsolete");
    await fails(publish(alpha, staged), 409, "job_obsolete");
    assert.deepEqual((await alpha.reader.search(version, vector3)).results, []);
    const current = { ...document("current", null, vector3), product_version: version };
    await ingest(alpha, "generation-current", current);
    assert.equal((await alpha.reader.search(version, vector3)).results[0].text, "fixture passage current");
  });
  await check("read/write and publisher privilege separation; job metadata scoped to its owner", async () => {
    await fails(alpha.reader.put("bypass", fact("bad")), 403, "credential_access_forbidden");
    await fails(alpha.writer.recall(vector3), 403, "credential_access_forbidden");
    await fails(bob.submit("admin", document("bob", null, vector3)), 403, "knowledge_publish_forbidden");
    await fails(bob.status("quickstart"), 404, "job_not_found");
    assert.equal((await beta.status("quickstart")).revision, "r1-beta");
    assert.equal((await alpha.status("quickstart")).phase, "staged");
  });
  await check("owner listing, keyset pages, correction, expiry, isolation and quota", async () => {
    await alpha.writer.put("a", fact("before"));
    await alpha.writer.put("a", fact("corrected"));
    await alpha.writer.put("b", fact("another"));
    await alpha.writer.put("c", { ...fact("expiring"), expires_at_ms: Date.now() + 1000 });
    const first = await alpha.list(undefined, 1);
    assert.deepEqual(first.results.map(row => row.text), ["corrected"]);
    assert.equal(first.next_after, "a");
    assert.equal((await alpha.list("a", 1)).results[0].key, "b");
    assert.deepEqual((await bob.list()).results, []);
    assert.deepEqual((await beta.list()).results, []);
    await sleep(1050);
    assert.deepEqual((await alpha.list()).results.map(row => row.key), ["a", "b"]);
    for (let i = 0; i < 127; i++) await bob.writer.put(`slot-${i}`, fact("slot"));
    const expires_at_ms = Date.now() + 1500;
    await bob.writer.put("expires-slot", { ...fact("slot"), expires_at_ms });
    await fails(bob.writer.put("over", fact("over")), 422, "memory_slot_limit");
    await bob.writer.put("slot-0", fact("still correctable"));
    await sleep(Math.max(0, expires_at_ms - Date.now() + 10));
    await bob.writer.put("over", fact("now fits"));
    await fails(bob.writer.put("another-over", fact("over")), 422, "memory_slot_limit");
  });
  await check("managed outage and invalid embeddings preserve active revision; retries are durable and bounded", async () => {
    const doc = { ...document("managed", "r1-alpha"), chunks: [
      { excerpt: "fixture managed A" }, { excerpt: "fixture managed B" },
    ] };
    await alpha.submit("managed", doc);
    await alpha.submit("managed", doc);
    await fails(alpha.submit("managed", { ...doc, source_uri: "https://example.org/changed" }), 409, "job_payload_conflict");
    providerMode = "fail";
    await fails(alpha.run("managed"), 502, "embedding_provider_unavailable");
    assert.equal((await alpha.status("managed")).phase, "retryable");
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage r1-alpha");
    await fails(publish(alpha, doc), 404, "revision_not_staged");
    await restart();
    assert.equal((await alpha.status("managed")).attempts, 1);
    providerMode = "invalid";
    await fails(alpha.run("managed"), 502, "embedding_provider_unavailable");
    assert.equal((await alpha.status("managed")).attempts, 2);
    providerMode = "ok";
    assert.equal((await alpha.run("managed")).attempts, 3);
    assert.equal((await alpha.run("managed")).phase, "staged");
    assert.equal(providerCalls, 3);
    await publish(alpha, doc);
    await publish(alpha, doc);
    assert.deepEqual((await alpha.reader.search("v1", vector3)).results.map(hit => hit.text), ["fixture managed A", "fixture managed B"]);
  });
  await check("held provider job cannot stage over a newer revision; publisher controls source visibility", async () => {
    const old = document("held", "managed");
    await alpha.submit("held", old);
    providerMode = "held";
    const oldRun = fails(alpha.run("held"), 409, "job_obsolete");
    for (let i = 0; i < 100 && !held.length; i++) await sleep(10);
    assert.equal(held.length, 1, "provider call must be pending");
    await fails(alpha.run("held"), 409, "job_running");
    const next = { ...document("restricted", "managed", vector3), readers: ["alice"] };
    await ingest(alpha, "restricted", next);
    held.pop()!();
    await oldRun;
    providerMode = "ok";
    assert.deepEqual((await bob.reader.search("v1", vector3)).results, []);
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage restricted");
    assert.equal((await beta.reader.search("v1", vector3)).results[0].text, "fixture passage r1-beta");
  });
  await check("confirmed rotation, forget and delete survive an actual stale store restore", async () => {
    await alpha.writer.put("restore", fact("must stay forgotten"));
    const queued = document("queued", "restricted", vector3);
    await alpha.submit("queued", queued);
    await alpha.run("queued");
    await stop!();
    await cp(store, join(root, "old-data"), { recursive: true });
    await start();
    await operator("rotate", "alpha", "alice", join(root, "rotated.json"));
    alpha = client(await credential("rotated"));
    await fails(original.reader.recall(vector3), 401, "invalid_credentials");
    await fails(original.writer.put("restore", fact("bad")), 401, "invalid_credentials");
    assert((await alpha.list()).results.some(row => row.key === "restore"));
    await alpha.writer.forget("restore");
    await alpha.deleteSource("v1", "guide");
    await alpha.deleteSource("v1", "guide");
    await fails(publish(alpha, queued), 409, "active_revision_mismatch");
    await fails(publish(alpha, { ...queued, expected_active: null }), 409, "job_obsolete");
    await operator("revoke", "alpha", "bob");
    await fails(bob.reader.search("v1", vector3), 401, "invalid_credentials");
    await assert.rejects(operator("grant", "alpha", "bob", join(root, "reused.json")));
    await assert.rejects(access(join(root, "reused.json")), { code: "ENOENT" });
    await operator("grant", "alpha", "new-bob", join(root, "new-bob.json"));
    assert.deepEqual((await client(await credential("new-bob")).list()).results, []);
    await stop!();
    await rename(store, join(root, "current-data"));
    await rename(join(root, "old-data"), store);
    await rm(cache, { recursive: true });
    await start();
    await fails(original.reader.recall(vector3), 401, "invalid_credentials");
    await fails(bob.reader.search("v1", vector3), 401, "invalid_credentials");
    await fails(alpha.reader.recall(vector3), 503, "preview_freshness_unavailable");
    await fails(alpha.reader.search("v1", vector3), 503, "preview_freshness_unavailable");
    await fails(alpha.list(), 503, "preview_freshness_unavailable");
    await fails(alpha.writer.put("new", fact("bad")), 503, "preview_freshness_unavailable");
    assert.equal((await beta.reader.search("v1", vector3)).results[0].text, "fixture passage r1-beta");
    await stop!();
    await rm(store, { recursive: true });
    await rename(join(root, "current-data"), store);
    await rm(cache, { recursive: true });
    await start();
    assert(!(await alpha.list()).results.some(row => row.key === "restore"));
    assert.deepEqual((await alpha.reader.search("v1", vector3)).results, []);
    await fails(original.reader.recall(vector3), 401, "invalid_credentials");
    await fails(bob.reader.search("v1", vector3), 401, "invalid_credentials");
  });
  await check("missing guard or credential store fails closed; fresh replacement revision is explicit", async () => {
    const guard = join(guards, "alpha.json");
    await rename(guard, `${guard}.saved`);
    await fails(alpha.list(), 503, "preview_freshness_unavailable");
    await rename(`${guard}.saved`, guard);
    await rename(manifest, `${manifest}.saved`);
    await fails(alpha.list(), 503, "preview_credentials_unavailable");
    await rename(`${manifest}.saved`, manifest);
    await ingest(alpha, "fresh", document("fresh", null, vector3));
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage fresh");
  });
  await check("provider attempt and project budgets reject further calls; BYO still works", async () => {
    providerMode = "fail";
    const tooMany = document("managed-exhausted", "fresh");
    await alpha.submit("exhausted-attempts", tooMany);
    for (let i = 0; i < 3; i++) await fails(alpha.run("exhausted-attempts"), 502, "embedding_provider_unavailable");
    await fails(alpha.run("exhausted-attempts"), 422, "job_attempt_limit");
    let remaining = 512 - providerChunks;
    for (let i = 0; remaining > 0; i++) {
      const chunks = Math.min(64, remaining);
      const job = `budget-${i}`;
      await alpha.submit(job, { ...tooMany, revision: job, chunks: Array.from({ length: chunks }, () => ({ excerpt: "fixture billable" })) });
      await fails(alpha.run(job), 502, "embedding_provider_unavailable");
      remaining -= chunks;
    }
    assert.equal(providerChunks, 512);
    await alpha.submit("exhausted-budget", { ...tooMany, revision: "exhausted-budget" });
    await fails(alpha.run("exhausted-budget"), 422, "embedding_project_budget");
    assert.equal(providerChunks, 512);
    await ingest(alpha, "byo-after-outage", document("byo-after-outage", "fresh", vector3));
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage byo-after-outage");
  });
  await check("durable but unconfirmed watermark intent reconciles on the next write", async () => {
    const path = join(guards, "alpha.json");
    const previous = JSON.parse(await readFile(path, "utf8"));
    await alpha.writer.put("intent", fact("durable"));
    const last = JSON.parse(await readFile(path, "utf8"));
    await stop!();
    await writeFile(path, JSON.stringify({ ...previous, pending: last.confirmed }));
    await start();
    await fails(alpha.list(), 503, "preview_freshness_unavailable");
    await alpha.writer.put("intent", fact("durable"));
    assert((await alpha.list()).results.some(row => row.key === "intent" && row.text === "durable"));
    const ledger = JSON.parse(await readFile(path, "utf8"));
    assert.equal(ledger.confirmed, last.confirmed);
    assert.equal(ledger.pending, null);
    assert.match(await readMetrics(), /graph_context_freshness_events_total\{event="intent_recovered"\} 1\b/);
  });
}

async function operational() {
  await invite("alpha", "cell-0", 3, "alice", "alpha");
  await invite("beta", "cell-1", 3, "alice", "beta");
  await operator("grant", "alpha", "bob", join(root, "bob.json"));
  await start();
  const originalBundle = await credential("alpha");
  let alpha = client(originalBundle);
  const original = alpha;
  const beta = client(await credential("beta"));
  const bob = client(await credential("bob"));

  const sensitive = "fixture-check-export-payload-is-not-a-metric";
  const graphToken = await readFile(join(root, "graph-token"), "utf8");
  const graph = async (query = "MATCH (a {id: 7})-[:FOLLOWS]->(b) RETURN b.id AS n") => {
    const res = await fetch(`${url}/v1/graphs/default/query`, {
      method: "POST",
      headers: { Authorization: `Bearer ${graphToken}`, "X-Graph-Namespace": "preview-fixture", "Content-Type": "application/json" },
      body: JSON.stringify({ query, cell_id: "cell-0" }),
    });
    const body = await res.json();
    assert.equal(res.status, 200, JSON.stringify(body));
    return body;
  };
  await graph("CREATE (a {id: 7})-[:FOLLOWS]->(b {id: 8})");

  await check("owner export round-trips exact vectors; confirmed bulk deletion stays in the owner's scope", async () => {
    const special = [1.000000000001, -0.5, 0.002];
    await alpha.writer.put("a", fact(sensitive, special));
    await alpha.writer.put("b", fact("beta in owner page"));
    await bob.writer.put("a", fact("bob"));
    await beta.writer.put("a", fact("separate project"));
    const first = await alpha.export({ kind: "memory" });
    assert(first.record?.kind === "memory" && first.record.key === "a");
    assert.equal(first.record.text, sensitive);
    assert.deepEqual(decodeExportVector(first.record), special);
    assert.equal(typeof first.next_after, "string");
    const second = await alpha.export({ kind: "memory", after: first.next_after as string });
    assert(second.record?.kind === "memory" && second.record.key === "b");
    await fails(alpha.writer.request("/v1/context/export", "POST", { kind: "memory" }), 403, "credential_access_forbidden");
    await fails(alpha.reader.request("/v1/memories", "DELETE", { confirm: true }), 403, "credential_access_forbidden");
    await fails(alpha.writer.request("/v1/memories", "DELETE", { confirm: false }), 400, "memory_delete_confirmation_required");
    assert.deepEqual(await alpha.forgetAll(), { deleted: 2 });
    assert.deepEqual(await alpha.forgetAll(), { deleted: 0 });
    assert.deepEqual(await alpha.export({ kind: "memory" }), { record: null, next_after: null });
    assert.equal((await bob.export({ kind: "memory" })).record?.text, "bob");
    assert.equal((await beta.export({ kind: "memory" })).record?.text, "separate project");
  });
  await check("knowledge export is limited to visible active revisions; continuation never mixes revisions", async () => {
    const first = {
      ...document("export-v1", null, vector3),
      sharing: "project" as const,
      chunks: [{ excerpt: "fixture public one", embedding: vector3 }, { excerpt: "fixture public two", embedding: [0, 1, 0] }],
    };
    await ingest(alpha, "export-v1", first);
    const query = { kind: "knowledge", product_version: "v1", source_id: "guide" } as const;
    const page = await bob.export(query);
    const cursor = page.next_after;
    assert(cursor !== null && typeof cursor === "object");
    const next = await bob.export({ ...query, after: cursor });
    assert(next.record?.kind === "knowledge" && next.record.revision === "export-v1" && next.record.chunk === 1);
    assert.deepEqual(decodeExportVector(next.record), [0, 1, 0]);
    assert.equal((await beta.export(query)).record, null);
    const revised = { ...document("export-v2", "export-v1", vector3), readers: ["alice"] };
    await alpha.submit("export-v2", revised);
    await alpha.run("export-v2");
    assert.equal((await bob.export(query)).record?.text, "fixture public one");
    await publish(alpha, revised);
    assert.equal((await bob.export({ ...query, after: cursor })).record, null);
    await fails(alpha.export({ ...query, after: cursor }), 409, "export_revision_changed");
    assert.equal((await alpha.export(query)).record?.text, "fixture passage export-v2");
  });
  await check("per-project context pause and resume leave graph HTTP and another project serving", async () => {
    await operator("pause", "alpha");
    try {
      await fails(alpha.export({ kind: "memory" }), 503, "context_project_paused");
      await fails(alpha.writer.put("disallowed", fact("x")), 503, "context_project_paused");
      assert.equal((await beta.export({ kind: "memory" })).record?.text, "separate project");
      assert.equal((await graph()).rows[0][0].value, 8);
    } finally { await operator("resume", "alpha"); }
    assert.deepEqual(await alpha.export({ kind: "memory" }), { record: null, next_after: null });
    assert.equal((await graph()).rows[0][0].value, 8);
    assert.match(await readMetrics(), /graph_context_requests_total\{operation="data_export",outcome="paused"\} 1\b/);
  });
  await check("eight real provider jobs fill admission; ninth gets a typed busy response; provider failure remains distinct", async () => {
    for (let i = 0; i < 8; i++) {
      await alpha.submit(`capacity-${i}`, { ...document("r1", null), source_id: `capacity-${i}` });
    }
    providerMode = "held";
    const runs = Promise.all(Array.from({ length: 8 }, (_, i) => alpha.run(`capacity-${i}`)));
    try {
      for (let i = 0; i < 110 && held.length < 8; i++) await sleep(10);
      assert.equal(held.length, 8, "provider jobs should occupy all eight admitted slots");
      await fails(beta.reader.recall(vector3), 503, "context_busy");
      assert.match(await readMetrics(), /\ngraph_context_in_flight 8\n/);
      assert.equal((await graph()).rows[0][0].value, 8);
    } finally {
      held.splice(0).forEach(release => release());
      await runs;
      providerMode = "ok";
    }
    assert.match(await readMetrics(), /\ngraph_context_in_flight 0\n/);
    const failing = document("outage", "export-v2");
    await alpha.submit("ops-outage", failing);
    providerMode = "fail";
    await fails(alpha.run("ops-outage"), 502, "embedding_provider_unavailable");
    providerMode = "ok";
    assert.equal((await alpha.reader.search("v1", vector3)).results[0].text, "fixture passage export-v2");
    const metrics = await readMetrics();
    assert.match(metrics, /graph_context_requests_total\{operation="memory_recall",outcome="busy"\} 1\b/);
    assert.match(metrics, /graph_context_requests_total\{operation="knowledge_ingest",outcome="provider"\} 1\b/);
    assert.match(metrics, /graph_context_request_seconds_bucket\{operation="knowledge_search",le="0.5"\}/);
    assert.match(metrics, /graph_context_requests_total\{operation="memory_delete",outcome="ok"\} 2\b/);
    for (const value of [sensitive, originalBundle.read, originalBundle.write, graphToken, "capacity-0", "export-v2"]) {
      assert(!metrics.includes(value), "metrics must not expose data or credentials");
    }
  });
  await check("stale-store fencing covers export and bulk deletion; compatible restore reopens without reviving data", async () => {
    await alpha.writer.put("must-not-reappear", fact(sensitive));
    await stop!();
    await cp(store, join(root, "old-data"), { recursive: true });
    await start();
    await operator("rotate", "alpha", "alice", join(root, "rotated.json"));
    alpha = client(await credential("rotated"));
    await operator("revoke", "alpha", "bob");
    assert.deepEqual(await alpha.forgetAll(), { deleted: 1 });
    await alpha.deleteSource("v1", "guide");
    await alpha.writer.put("retained", fact("fixture retained data"));
    await stop!();
    await rename(store, join(root, "current-data"));
    await rename(join(root, "old-data"), store);
    await rm(cache, { recursive: true });
    const staleStart = performance.now();
    await start();
    await fails(original.export({ kind: "memory" }), 401, "invalid_credentials");
    await fails(bob.export({ kind: "memory" }), 401, "invalid_credentials");
    await fails(alpha.export({ kind: "memory" }), 503, "preview_freshness_unavailable");
    await fails(alpha.export({ kind: "knowledge", product_version: "v1", source_id: "guide" }), 503, "preview_freshness_unavailable");
    await fails(alpha.forgetAll(), 503, "preview_freshness_unavailable");
    const staleMs = performance.now() - staleStart;
    const staleMetrics = await readMetrics();
    assert.match(staleMetrics, /graph_context_freshness_events_total\{event="snapshot_mismatch"\} [1-9]\d*\b/);
    assert.match(staleMetrics, /graph_context_freshness_events_total\{event="read_retry"\} [1-9]\d*\b/);
    assert.match(staleMetrics, /graph_context_requests_total\{operation="data_export",outcome="stale"\} 2\b/);
    assert.equal((await beta.export({ kind: "memory" })).record?.text, "separate project");
    assert.equal((await graph()).rows[0][0].value, 8);
    await stop!();
    await rm(store, { recursive: true });
    await rename(join(root, "current-data"), store);
    await rm(cache, { recursive: true });
    const recoveryStart = performance.now();
    await start();
    assert.equal((await alpha.export({ kind: "memory" })).record?.text, "fixture retained data");
    assert.deepEqual((await alpha.list()).results.map(row => row.key), ["retained"]);
    assert.equal((await alpha.export({ kind: "knowledge", product_version: "v1", source_id: "guide" })).record, null);
    await fails(original.export({ kind: "memory" }), 401, "invalid_credentials");
    console.log(JSON.stringify({ drill: "restore", stale_rejection_ms: +staleMs.toFixed(2),
      current_reopen_ms: +(performance.now() - recoveryStart).toFixed(2) }));
    const ledger = join(guards, "alpha.json");
    await rename(ledger, `${ledger}.missing`);
    try {
      await fails(alpha.export({ kind: "memory" }), 503, "preview_freshness_unavailable");
      assert.match(await readMetrics(), /graph_context_freshness_events_total\{event="guard_unavailable"\} 1\b/);
    } finally { await rename(`${ledger}.missing`, ledger); }
  });
}

async function setupCapacity() {
  await invite("alpha", "cell-0", 1536, "alice", "alpha");
  await start();
  const alpha = client(await credential("alpha"));
  const embedding = (seed: number) => {
    let state = seed;
    return Array.from({ length: 1536 }, () => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      return ((state % 2001) - 1000) / 1000;
    });
  };
  for (let doc = 0; doc < 8; doc++) {
    const input = {
      ...document("r1", null, vector(1536)), source_id: `doc-${doc}`,
      chunks: Array.from({ length: 64 }, (_, i) => ({
        excerpt: `fixture passage ${i} ${"HydraDB preview exact search. ".repeat(8)}`,
        embedding: embedding(doc * 64 + i),
      })),
    };
    await ingest(alpha, `job-${doc}`, input);
  }
  const overflow = document("overflow", null, vector(1536));
  await alpha.submit("overflow", overflow);
  await alpha.run("overflow");
  await fails(publish(alpha, overflow), 422, "preview_active_chunk_limit");
  for (let i = 0; i < 128; i++) await alpha.writer.put(`fact-${i}`, fact("fixture fact", embedding(i)));
  return { alpha, embedding };
}

async function benchmark() {
  const { alpha, embedding } = await setupCapacity();
  const samples = 32;
  for (const [workload, count] of [["knowledge", 512], ["memory", 128]] as const) {
    for (const concurrency of [1, 4, 8]) {
      let cursor = 0;
      const times: number[] = [];
      const vectors = Array.from({ length: samples }, (_, i) => embedding(30_000 + i));
      const start = performance.now();
      await Promise.all(Array.from({ length: concurrency }, async () => {
        for (let i = cursor++; i < samples; i = cursor++) {
          const t = performance.now();
          const result = workload === "knowledge"
            ? await alpha.reader.search("v1", vectors[i], 10)
            : await alpha.reader.recall(vectors[i], 10);
          assert.equal(result.results.length, 10);
          times.push(performance.now() - t);
        }
      }));
      times.sort((a, b) => a - b);
      const p = (percentile: number) => Number(times[Math.ceil(times.length * percentile) - 1].toFixed(2));
      console.log(JSON.stringify({ workload, count, dimension: 1536, concurrency, success: times.length,
        p50_ms: p(.50), p95_ms: p(.95), p99_ms: p(.99), rps: +(samples * 1000 / (performance.now() - start)).toFixed(2) }));
      assert(p(.95) < 500, "local preview p95 gate: 500 ms");
    }
  }
}

async function mixed() {
  const { alpha, embedding } = await setupCapacity();
  const observations = { memory: [] as number[], knowledge: [] as number[] };
  const degraded = { memory: 0, knowledge: 0 };
  const attempts = { memory: 0, knowledge: 0 };
  const rpsStart = performance.now();
  const tasks = [
    ...(["memory", "knowledge"] as const).flatMap(workload => [0, 1].map(lane => async () => {
      for (let i = 0; i < 32; i++) {
        const start = performance.now();
        const vector = embedding(9000 + 32 * lane + i);
        attempts[workload]++;
        try {
          const result = workload === "memory" ? await alpha.reader.recall(vector, 10) : await alpha.reader.search("v1", vector, 10);
          assert.equal(result.results.length, 10);
          observations[workload].push(performance.now() - start);
        } catch (error) {
          if (!(error instanceof ContextHttpError && error.status === 503
            && ["preview_freshness_unavailable", "visibility_changed_retry"].includes(error.code ?? ""))) throw error;
          degraded[workload]++;
        }
      }
    })),
    async () => {
      for (let i = 0; i < 12; i++) {
        await alpha.writer.forget("fact-0");
        if (i < 11) await alpha.writer.put("fact-0", fact("fixture rewritten fact", embedding(i)));
        await sleep(60);
      }
    },
    async () => {
      for (let i = 0; i < 6; i++) {
        const doc = {
          ...document(`mixed-${i}`, i === 0 ? "r1" : `mixed-${i - 1}`, vector(1536)), source_id: "doc-0",
          chunks: Array.from({ length: 64 }, (_, j) => ({
            excerpt: `fixture mixed passage ${i} ${j}`, embedding: embedding(600 * i + j),
          })),
        };
        await ingest(alpha, `mixed-${i}`, doc);
        await sleep(80);
      }
    },
  ];
  await Promise.all(tasks.map(task => task()));
  const readAfter = await alpha.reader.recall(embedding(10), 32);
  assert(!readAfter.results.some(row => row.kind === "memory" && row.key === "fact-0"));
  assert.notEqual((await alpha.list()).results[0]?.key, "fact-0");
  const published = await alpha.export({ kind: "knowledge", product_version: "v1", source_id: "doc-0" });
  assert(published.record?.kind === "knowledge" && published.record.revision === "mixed-5");
  for (const workload of ["memory", "knowledge"] as const) {
    const times = observations[workload].sort((a, b) => a - b);
    assert(times.length, `no successful ${workload} reads during the mixed fixture`);
    const p = (n: number) => +times[Math.ceil(times.length * n) - 1].toFixed(2);
    console.log(JSON.stringify({ workload, reads: attempts[workload], success: times.length, freshness_rejected: degraded[workload],
      dimensions: 1536, concurrent_clients: 6, memory_deletes: 12, memory_puts: 11, replacements: 6,
      p50_ms: p(.50), p95_ms: p(.95), p99_ms: p(.99), wall_ms: +(performance.now() - rpsStart).toFixed(2) }));
    assert(p(.95) < 500);
  }
  const metrics = await readMetrics();
  const retries = Number(/graph_context_freshness_events_total\{event="read_retry"\} (\d+)\b/.exec(metrics)?.[1] ?? "0");
  console.log(JSON.stringify({ measurement: "mixed_snapshot_retries", retries }));
}

try {
  await operator("init", `http://127.0.0.1:${providerAddress.port}/embeddings`);
  if (mode === "benchmark") await benchmark();
  else if (mode === "mixed") await mixed();
  else if (mode === "ops") {
    await operational();
    console.log(`agent-context-ops-ok (${checks} checks)`);
  }
  else {
    await correct();
    console.log(`agent-context-preview-ok (${checks} checks)`);
  }
} catch (error) {
  console.error(log);
  throw error;
} finally {
  for (const release of held.splice(0)) release();
  provider.close();
  try { await stop?.(); }
  finally { await rm(root, { recursive: true, force: true }); }
}
