import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { request } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { ContextClient, ContextHttpError, knowledgeWorkflow, memoryWorkflow } from "./quickstart.ts";

const node = process.env.GRAPH_CONTEXT_NODE;
assert(node, "set GRAPH_CONTEXT_NODE or run the just recipe");
const bench = process.argv[2] === "benchmark";
const root = await mkdtemp(join(tmpdir(), "hydradb-context-"));
const path = join(root, "principals.json");
const credentials = Array.from({ length: 5 }, () => randomBytes(32).toString("base64url"));
const [legacy, alice, bob, other, publisher] = credentials;
const digest = (token: string) => createHash("sha256").update(token).digest("hex");
const dimensions = bench ? [384, 1536] : [3, 3];
const config = {
  projects: [
    {
      project: "alpha", cell: "cell-0", model: "test-model", dimension: dimensions[0],
      principals: [
        { subject: "alice", token_sha256: digest(alice) },
        { subject: "bob", token_sha256: digest(bob) },
        { subject: "indexer", publish_knowledge: true, token_sha256: digest(publisher) },
      ],
    },
    {
      project: "beta", cell: "cell-1", model: "test-model", dimension: dimensions[1],
      principals: [{ subject: "alice", publish_knowledge: true, token_sha256: digest(other) }],
    },
  ],
};
await writeFile(path, JSON.stringify(config), { mode: 0o600 });
await writeFile(join(root, "legacy"), legacy, { mode: 0o600 });
await mkdir(join(root, "store"));
await mkdir(join(root, "cache"));

async function availablePorts() {
  const listeners = Array.from({ length: 3 }, () => createServer().listen(0, "127.0.0.1"));
  await Promise.all(listeners.map(listener => once(listener, "listening")));
  const ports = listeners.map(listener => {
    const address = listener.address();
    assert(address && typeof address !== "string");
    return address.port;
  });
  await Promise.all(listeners.map(listener => new Promise(resolve => listener.close(resolve))));
  return ports;
}

const [http, bolt, admin] = await availablePorts();
const url = `http://127.0.0.1:${http}`;
const recallPath = "/v1/memories:recall";
const loopback = { allowLoopbackHttp: true };
const caller = new ContextClient(url, alice, "test-model", loopback);
const peer = new ContextClient(url, bob, "test-model", loopback);
const separate = new ContextClient(url, other, "test-model", loopback);
const writer = new ContextClient(url, publisher, "test-model", loopback);
let stop: (() => Promise<void>) | undefined;
let log = "";

async function start(flag?: string) {
  const child = spawn(node!, [], {
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, HOME: process.env.HOME, RUST_LOG: "warn", RUST_MIN_STACK: "33554432",
      CLOUD_PROVIDER: "local", LOCAL_PATH: join(root, "store"),
      GRAPH_USAGE_REPORT_ENABLED: "false", GRAPH_NAMESPACE: "context-test", GRAPH_ID: "default",
      GRAPH_CELLS: "cell-0,cell-1", GRAPH_CELL_ID: "cell-0", GRAPH_DATA_PATH: "data",
      GRAPH_ALLOW_PLAINTEXT: "true", GRAPH_AUTH_TOKEN_FILE: join(root, "legacy"),
      GRAPH_DATA_CACHE_BYTES: "67108864", GRAPH_DATA_CACHE_DIR: join(root, "cache"),
      GRAPH_BOLT_NODE_ADDRESSES: `node-0=127.0.0.1:${bolt}`,
      GRAPH_NODE_ID: "node-0", GRAPH_BOLT_ADDR: `127.0.0.1:${bolt}`,
      GRAPH_ADVERTISED_BOLT_ADDR: `127.0.0.1:${bolt}`, GRAPH_HTTP_ADDR: `127.0.0.1:${http}`,
      GRAPH_ADMIN_ADDR: `127.0.0.1:${admin}`, GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE: path,
      ...(flag === undefined ? {} : { GRAPH_AGENT_CONTEXT: flag }),
    },
  });
  log = "";
  const append = (data: Buffer) => { log = (log + String(data)).slice(-12_000); };
  child.stderr.on("data", append);
  child.stdout.on("data", append);
  const done = once(child, "exit");
  stop = async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
    const killer = setTimeout(() => child.kill("SIGKILL"), 15_000);
    try {
      const [code] = await done;
      assert.equal(code, 0, "graph-node did not stop cleanly");
    } finally {
      clearTimeout(killer);
      stop = undefined;
    }
  };
  for (let attempt = 0; attempt < 120; attempt++) {
    if (child.exitCode !== null) throw new Error(`graph-node exited ${child.exitCode}`);
    try {
      if ((await fetch(`http://127.0.0.1:${admin}/readyz`, { signal: AbortSignal.timeout(500) })).ok) return;
    } catch {}
    await sleep(100);
  }
  throw new Error("graph-node not ready");
}

let checks = 0;
async function check(name: string, test: () => Promise<void>) {
  await test();
  checks++;
  console.log(`ok ${checks} - ${name}`);
}

const vec = [1, 0, 0];
const query = { model: "test-model", embedding: vec, top_k: 5 };
const input = {
  model: query.model,
  memory: {
    key: "city", text: "Lives in Quito", correction: "Lives in Lima", source: "user-approved",
    embedding: vec, corrected_embedding: [0, 1, 0],
  },
  document: {
    source_id: "guide", product_version: "v1", revision: "r1", source_uri: "https://example.org/guide",
    chunks: [{ excerpt: "First revision", embedding: vec }, { excerpt: "Old tail", embedding: vec }],
  },
  query_embedding: vec,
};
const fact = (text: string, embedding = vec) => ({ text, source: "user-approved", embedding });
const revision = (rev: string, expected_active: string | null) => ({
  source_id: "guide", product_version: "v1", revision: rev, expected_active,
});
const staged = (rev: string, excerpt: string) => ({ ...input.document, revision: rev, chunks: [{ excerpt, embedding: vec }] });

async function fails(promise: Promise<unknown>, status: number, code?: string) {
  await assert.rejects(promise, (error: unknown) =>
    error instanceof ContextHttpError && error.status === status && (code === undefined || error.code === code));
}

async function raw(path: string, credential: string | null, content: unknown, extra: Record<string, string> = {}) {
  return fetch(`${url}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...(credential ? { Authorization: `Bearer ${credential}` } : {}), ...extra },
    body: JSON.stringify(content),
    signal: AbortSignal.timeout(12_000),
  });
}

async function cypher(credential: string, query = "MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN b.id AS n") {
  return raw("/v1/graphs/default/query", credential, { cell_id: "cell-0", query }, {
    "X-Graph-Namespace": "context-test",
  });
}

async function tests() {
  await check("feature off by default; existing HTTP query still works", async () => {
    await start();
    for (const route of [recallPath, "/v1/knowledge/search", "/v1/knowledge/ingest", "/v1/knowledge/publish"]) {
      assert.equal((await raw(route, alice, query)).status, 404);
    }
    const created = await cypher(legacy, "CREATE (a {id: 1})-[:FOLLOWS]->(b {id: 7})");
    assert.equal(created.status, 200, await created.text());
    const res = await cypher(legacy);
    const body = await res.json();
    assert.equal(res.status, 200, JSON.stringify(body));
    assert.deepEqual(body.columns, ["n"]);
    assert.equal(body.rows[0][0].value, 7);
    await stop!();
  });
  await start("true");
  await check("verified principal required; graph credential and context credentials are distinct", async () => {
    for (const credential of [null, legacy, randomBytes(32).toString("hex")]) {
      const res = await raw(recallPath, credential, query, { "X-Project": "alpha", "X-Subject": "alice" });
      assert.equal(res.status, 401);
      assert.equal(res.headers.get("cache-control"), "no-store");
      assert.equal(res.headers.get("www-authenticate"), "Bearer");
    }
    assert.equal((await cypher(alice)).status, 401);
    assert.equal((await cypher(legacy)).status, 200);
    assert.equal((await raw(recallPath, null, query, { Authorization: `bearer ${alice}` })).status, 200);
    assert.equal((await raw(recallPath, alice, { ...query, subject: "bob" })).status, 422);
    await fails(caller.ingest(input.document), 403, "knowledge_publish_forbidden");
    await fails(caller.publish(revision("r1", null)), 403, "knowledge_publish_forbidden");
  });
  await check("quickstart memory put, fresh session, correction, delete and source", async () => {
    const output = await memoryWorkflow(url, alice, input, loopback);
    assert.deepEqual(output.recalled.results, [{
      kind: "memory", key: "city", text: "Lives in Quito", source: "user-approved", expires_at_ms: null, score: 1,
    }]);
    assert.equal(output.corrected.results[0].text, "Lives in Lima");
    assert.equal(output.corrected.results[0].score, 0);
    assert.deepEqual(output.forgotten.results, []);
  });
  await check("same key in two users and two projects never crosses a credential boundary", async () => {
    await caller.put("shared-key", fact("Alpha Alice"));
    await peer.put("shared-key", fact("Alpha Bob"));
    await separate.put("shared-key", fact("Beta Alice"));
    for (const [client, text] of [[caller, "Alpha Alice"], [peer, "Alpha Bob"], [separate, "Beta Alice"]] as const) {
      assert.deepEqual((await client.recall(vec)).results.map(hit => hit.text), [text]);
    }
    const res = await raw(recallPath, alice, query, { "X-Project": "beta", "X-Subject": "bob", "X-Graph-Namespace": "beta" });
    assert.equal(res.status, 200);
    assert.deepEqual((await res.json()).results.map((hit: { text: string }) => hit.text), ["Alpha Alice"]);
  });
  await check("exact cosine, signed scores, top-k and deterministic storage-key ties", async () => {
    await caller.put("tie-b", fact("b", [0, 1e300, 0]));
    await caller.put("tie-a", fact("a", [0, 1e-300, 0]));
    await caller.put("negative", fact("negative", [0, -1, 0]));
    for (let attempt = 0; attempt < 3; attempt++) {
      const result = await caller.recall([0, 1, 0], 4);
      assert.deepEqual(result.results.map(hit => [hit.text, hit.score]), [["a", 1], ["b", 1], ["Alpha Alice", 0], ["negative", -1]]);
    }
    assert.equal((await caller.recall([0, 1, 0], 1)).results[0].text, "a");
    await caller.forget("tie-a");
    await caller.forget("tie-b");
    await caller.forget("negative");
  });
  await check("expiry is enforced independently of delete", async () => {
    const expires_at_ms = Date.now() + 2400;
    await caller.put("temporary", { ...fact("Temporary"), expires_at_ms });
    assert((await caller.recall(vec)).results.some(result => result.text === "Temporary"));
    await sleep(Math.max(0, expires_at_ms - Date.now() + 15));
    assert(!(await caller.recall(vec)).results.some(result => result.text === "Temporary"));
    await fails(caller.put("expired-at-write", { ...fact("Past"), expires_at_ms: Date.now() - 1000 }), 400, "expiry_in_past");
  });
  await check("quickstart knowledge ingest, publish, shared evidence and citation", async () => {
    const output = await knowledgeWorkflow(url, publisher, bob, input, loopback);
    assert.deepEqual(output.results[0], {
      kind: "knowledge", source_id: "guide", product_version: "v1", revision: "r1",
      source_uri: "https://example.org/guide", chunk: 0, text: "First revision", score: 1,
    });
    assert.deepEqual(output.results.map(hit => hit.text), ["First revision", "Old tail"]);
    assert.equal((await caller.search("v1", vec)).results.length, 2);
    assert.deepEqual((await separate.search("v1", vec)).results, []);
    assert.deepEqual((await caller.search("v2", vec)).results, []);
    assert.deepEqual((await caller.recall(vec)).results.map(hit => hit.kind), ["memory"]);
    await separate.ingest({ ...input.document, chunks: [{ excerpt: "Beta guide", embedding: vec }] });
    await separate.publish(revision("r1", null));
    assert.deepEqual((await separate.search("v1", vec)).results.map(hit => hit.text), ["Beta guide"]);
    assert.deepEqual((await caller.search("v1", vec)).results.map(hit => hit.text), ["First revision", "Old tail"]);
  });
  await check("idempotent ingest/publish, immutable revision and failed publish leave old active revision intact", async () => {
    await writer.ingest(input.document);
    await writer.publish(revision("r1", null));
    await fails(writer.ingest(staged("r1", "Alters immutable payload")), 409, "revision_payload_conflict");
    await writer.ingest(staged("r2", "Second revision"));
    await fails(writer.publish(revision("r2", "wrong")), 409, "active_revision_mismatch");
    await fails(writer.publish(revision("missing", "r1")), 404, "revision_not_staged");
    assert.deepEqual((await caller.search("v1", vec)).results.map(hit => hit.text), ["First revision", "Old tail"]);
    const publishing = writer.publish(revision("r2", "r1"));
    const during = await Promise.all(Array.from({ length: 4 }, () => caller.search("v1", vec)));
    await publishing;
    for (const snapshot of during) {
      const texts = snapshot.results.map(hit => hit.text);
      assert(
        JSON.stringify(texts) === JSON.stringify(["First revision", "Old tail"]) ||
        JSON.stringify(texts) === JSON.stringify(["Second revision"]),
        "search must see one complete revision",
      );
    }
    await writer.publish(revision("r2", "r1"));
    await fails(writer.publish(revision("r1", "r2")), 409, "revision_already_superseded");
    assert.deepEqual((await caller.search("v1", vec)).results.map(hit => hit.text), ["Second revision"]);
  });
  await check("concurrent promotion CAS admits exactly one successor", async () => {
    await writer.ingest(staged("r3", "Third revision"));
    await writer.ingest(staged("r4", "Fourth revision"));
    const promotions = await Promise.allSettled([writer.publish(revision("r3", "r2")), writer.publish(revision("r4", "r2"))]);
    assert.equal(promotions.filter(result => result.status === "fulfilled").length, 1);
    const winner = promotions[0].status === "fulfilled" ? "r3" : "r4";
    const loser = promotions[0].status === "rejected" ? promotions[0] : promotions[1];
    assert(loser.status === "rejected" && loser.reason.code === "active_revision_mismatch");
    const hits = (await caller.search("v1", vec)).results;
    assert(hits.length === 1 && hits[0].kind === "knowledge" && hits[0].revision === winner);
  });
  await check("wrong dimensions/model, zero/non-finite vectors, top-k and request caps are explicit failures", async () => {
    await fails(caller.recall([1, 0]), 400, "embedding_dimension_mismatch");
    await fails(caller.recall([0, 0, 0]), 400, "invalid_embedding");
    await fails(caller.recall(vec, 33), 422, "top_k_limit");
    await fails(caller.put("large", fact("x".repeat(4097))), 422, "text_bytes_limit");
    await fails(new ContextClient(url, alice, "other-model", loopback).recall(vec), 400, "embedding_model_mismatch");
    await fails(writer.ingest({ ...input.document, chunks: [] }), 422, "chunk_count_limit");
    assert.equal((await raw(recallPath, alice, { ...query, extra: "x".repeat(1024 * 1024) })).status, 413);
    for (const number of ["1e999", "-1e999", "NaN", "null"]) {
      const res = await fetch(`${url}${recallPath}`, {
        method: "POST", headers: { Authorization: `Bearer ${alice}`, "Content-Type": "application/json" },
        body: `{"model":"test-model","embedding":[${number},0,0],"top_k":1}`,
      });
      assert([400, 422].includes(res.status), `non-finite value returned ${res.status}`);
    }
  });
  await check("response bytes cap rejects instead of returning partial top-k", async () => {
    const document = {
      ...input.document, product_version: "response-limit",
      chunks: Array.from({ length: 17 }, () => ({ excerpt: "x".repeat(4096), embedding: vec })),
    };
    await writer.ingest(document);
    await writer.publish({ ...revision("r1", null), product_version: document.product_version });
    await fails(caller.search(document.product_version, vec, 17), 422, "response_bytes_limit");
    assert.equal((await caller.search(document.product_version, vec, 1)).results.length, 1);
  });
  await check("request deadline covers request body and returns 504", async () => {
    const status = await new Promise<number | undefined>((resolve, reject) => {
      const req = request(`${url}${recallPath}`, {
        method: "POST",
        headers: { Authorization: `Bearer ${alice}`, "Content-Type": "application/json", "Content-Length": "100" },
      }, res => {
        res.resume();
        res.on("end", () => { resolve(res.statusCode); req.destroy(); });
      });
      req.on("error", reject);
      req.setTimeout(6000, () => req.destroy(new Error("timed out waiting for server deadline")));
      req.write("{");
    });
    assert.equal(status, 504);
  });
  await check("candidate cap never returns truncated results", async () => {
    const product_version = "candidate-limit";
    const chunks = Array.from({ length: 64 }, () => ({ excerpt: "candidate", embedding: vec }));
    for (let i = 0; i < 65; i++) {
      const source_id = `doc-${i.toString().padStart(3, "0")}`;
      await writer.ingest({ ...input.document, product_version, source_id, chunks: i === 64 ? chunks.slice(0, 1) : chunks });
      await writer.publish({ ...revision("r1", null), product_version, source_id });
      if (i === 63) assert.equal((await caller.search(product_version, vec, 1)).results.length, 1);
    }
    await fails(caller.search(product_version, vec, 1), 422, "candidate_limit");
  });
  await check("acknowledged memory and knowledge work across a clean restart", async () => {
    const before = await caller.search("v1", vec);
    await caller.put("delete-before-restart", fact("Will delete"));
    await caller.forget("delete-before-restart");
    await stop!();
    await start("true");
    assert.deepEqual((await caller.recall(vec)).results.map(hit => hit.text), ["Alpha Alice"]);
    assert.deepEqual((await peer.recall(vec)).results.map(hit => hit.text), ["Alpha Bob"]);
    assert.deepEqual((await separate.recall(vec)).results.map(hit => hit.text), ["Beta Alice"]);
    assert.deepEqual(await caller.search("v1", vec), before);
  });
  await check("configured embedding model/dimension cannot reinterpret a persisted collection", async () => {
    await stop!();
    config.projects[0].model = "changed-model";
    await writeFile(path, JSON.stringify(config));
    await start("true");
    const changed = new ContextClient(url, alice, "changed-model", loopback);
    await fails(changed.recall(vec), 409, "collection_configuration_mismatch");
    await fails(changed.put("new", fact("Misconfigured")), 409, "collection_configuration_mismatch");
  });
}

function embedding(dimensions: number, seed: number) {
  let state = seed;
  return Array.from({ length: dimensions }, () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return ((state % 2001) - 1000) / 1000;
  });
}

async function sample(label: string, dimension: number, count: number, concurrency: number, query: (index: number) => Promise<unknown>) {
  const samples: number[] = [];
  const failures: Record<string, number> = {};
  const rounds = 32;
  let cursor = 0;
  const started = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    for (let i = cursor++; i < rounds; i = cursor++) {
      const t = performance.now();
      try {
        await query(i);
        samples.push(performance.now() - t);
      } catch (error) {
        if (!(error instanceof ContextHttpError)) throw error;
        const code = `${error.status}/${error.code}`;
        failures[code] = (failures[code] ?? 0) + 1;
      }
    }
  }));
  samples.sort((a, b) => a - b);
  const percentile = (p: number) => samples.length ? Number(samples[Math.ceil(samples.length * p) - 1].toFixed(2)) : null;
  console.log(JSON.stringify({
    label, dimension, count, concurrency, requests: rounds, success: samples.length, failures,
    p50_ms: percentile(0.5), p95_ms: percentile(0.95), p99_ms: percentile(0.99),
    successful_per_second: Number((samples.length * 1000 / (performance.now() - started)).toFixed(2)),
  }));
}

async function benchmark() {
  await start("true");
  for (const [client, reader, dimension] of [[writer, caller, dimensions[0]], [separate, separate, dimensions[1]]] as const) {
    const product_version = "bench";
    const queries = Array.from({ length: 32 }, (_, i) => embedding(dimension, 100_000 + i));
    let count = 0;
    for (const target of [128, 512, 2048, 4096]) {
      while (count < target) {
        const base = count;
        const source_id = `doc-${base.toString().padStart(6, "0")}`;
        const chunks = Array.from({ length: 64 }, (_, i) => ({
          excerpt: `Passage ${base + i}: ${"HydraDB stores agent context and published knowledge. ".repeat(5)}`,
          embedding: embedding(dimension, base + i),
        }));
        await client.ingest({ ...input.document, product_version, source_id, chunks });
        await client.publish({ ...revision("r1", null), product_version, source_id });
        count += chunks.length;
      }
      for (const concurrency of [1, 4, 8]) {
        await sample("knowledge", dimension, target, concurrency, async i => {
          const results = await reader.search(product_version, queries[i], 10);
          assert.equal(results.results.length, 10);
        });
      }
    }
    for (let i = 0; i < 512; i += 4) {
      await Promise.all(Array.from({ length: 4 }, (_, j) => reader.put(`fact-${i + j}`, fact(`Fact ${i + j}`, embedding(dimension, i + j)))));
    }
    for (const concurrency of [1, 4, 8]) {
      await sample("memory", dimension, 512, concurrency, async i => {
        const results = await reader.recall(queries[i], 10);
        assert.equal(results.results.length, 10);
      });
    }
  }
}

try {
  if (bench) await benchmark();
  else {
    await tests();
    console.log(`agent-context-smoke-ok (${checks} checks)`);
  }
} catch (error) {
  console.error(log);
  throw error;
} finally {
  try { await stop?.(); }
  finally { await rm(root, { recursive: true, force: true }); }
}
