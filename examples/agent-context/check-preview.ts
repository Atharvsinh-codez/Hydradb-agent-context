import assert from "node:assert/strict";
import { spawn, execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer as httpServer } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { ContextHttpError } from "./quickstart.ts";
import { type Bundle, PreviewClient, type PreviewDocument } from "./preview.ts";

const binary = process.env.GRAPH_CONTEXT_NODE;
assert(binary, "Run the just recipe or set GRAPH_CONTEXT_NODE");
const bench = process.argv[2] === "benchmark";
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
let held: (() => void) | undefined;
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
  if (mode === "held") await new Promise<void>(resolve => { held = resolve; });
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
const exec = promisify(execFile);
const operator = (...args: string[]) => exec(process.execPath, ["examples/agent-context/operator.ts", manifest, guards, ...args]);
const credential = async (name: string): Promise<Bundle> => JSON.parse(await readFile(join(root, `${name}.json`), "utf8"));
const invite = (project: string, cell: string, dimension: number, subject: string, name: string) =>
  operator("invite", project, cell, "fixture-v1", String(dimension), subject, join(root, `${name}.json`), "publisher");
let stop: (() => Promise<void>) | undefined;
let log = "";

async function start() {
  await mkdir(cache, { recursive: true });
  const child = spawn(binary!, [], {
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, HOME: process.env.HOME, RUST_MIN_STACK: "33554432", RUST_LOG: "warn",
      CLOUD_PROVIDER: "local", LOCAL_PATH: store, GRAPH_NAMESPACE: "preview-fixture", GRAPH_ID: "default",
      GRAPH_CELLS: "cell-0,cell-1", GRAPH_CELL_ID: "cell-0", GRAPH_DATA_PATH: "graph-data",
      GRAPH_ALLOW_PLAINTEXT: "true", GRAPH_USAGE_REPORT_ENABLED: "false", GRAPH_AUTH_TOKEN_FILE: join(root, "graph-token"),
      GRAPH_DATA_CACHE_BYTES: "67108864", GRAPH_DATA_CACHE_DIR: cache,
      GRAPH_NODE_ID: "node-0", GRAPH_BOLT_NODE_ADDRESSES: `node-0=127.0.0.1:${bolt}`, GRAPH_BOLT_ADDR: `127.0.0.1:${bolt}`,
      GRAPH_ADVERTISED_BOLT_ADDR: `127.0.0.1:${bolt}`, GRAPH_HTTP_ADDR: `127.0.0.1:${http}`, GRAPH_ADMIN_ADDR: `127.0.0.1:${admin}`,
      GRAPH_AGENT_CONTEXT: "true", GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE: manifest, GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR: guards,
    },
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
        env: { ...process.env, HYDRADB_URL: url },
      });
      const result = JSON.parse(stdout);
      assert.equal(result.recalled.results[0].text, `fixture memory ${name}`);
      assert.deepEqual(result.forgotten.results, []);
      assert.equal(result.knowledge.results[0].revision, id);
    }
    assert.equal(providerCalls, 0, "BYO must never call the adapter");
  });
  let alpha = new PreviewClient(url, await credential("alpha"));
  const original = alpha;
  const beta = new PreviewClient(url, await credential("beta"));
  await operator("grant", "alpha", "bob", join(root, "bob.json"));
  const bob = new PreviewClient(url, await credential("bob"));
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
    for (let i = 0; i < 100 && !held; i++) await sleep(10);
    assert(held, "provider call must be pending");
    await fails(alpha.run("held"), 409, "job_running");
    const next = { ...document("restricted", "managed", vector3), readers: ["alice"] };
    await ingest(alpha, "restricted", next);
    held();
    held = undefined;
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
    alpha = new PreviewClient(url, await credential("rotated"));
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
  });
}

async function benchmark() {
  await invite("alpha", "cell-0", 1536, "alice", "alpha");
  await start();
  const alpha = new PreviewClient(url, await credential("alpha"));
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

try {
  await operator("init", `http://127.0.0.1:${providerAddress.port}/embeddings`);
  if (bench) await benchmark();
  else {
    await correct();
    console.log(`agent-context-preview-ok (${checks} checks)`);
  }
} catch (error) {
  console.error(log);
  throw error;
} finally {
  held?.();
  provider.close();
  try { await stop?.(); }
  finally { await rm(root, { recursive: true, force: true }); }
}
