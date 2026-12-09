import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { type Bundle, PreviewClient, type PreviewDocument } from "./preview.ts";
import { ContextHttpError } from "./quickstart.ts";

const [url, alicePath, bobPath] = process.argv.slice(2);
assert(url && /^http:\/\/127\.0\.0\.1:\d+$/.test(url) && alicePath && bobPath,
  "Usage: onboarding.ts http://127.0.0.1:PORT ALICE_BUNDLE BOB_BUNDLE");

async function session(path: string) {
  const bundle: Bundle = JSON.parse(await readFile(path, "utf8"));
  return new PreviewClient(url, bundle, { allowLoopbackHttp: true });
}

const vector = [1, 0, 0];
const key = "preferred-units";
const fact = { text: "Use metric units for the fixture", source: "fixture-user-approved", embedding: vector };
const firstSession = await session(alicePath);
const wrongScope = (error: unknown) =>
  error instanceof ContextHttpError && error.status === 403 && error.code === "credential_access_forbidden";
await assert.rejects(firstSession.reader.put(key, fact), wrongScope);
await assert.rejects(firstSession.writer.recall(vector), wrongScope);
console.log("OK: read and write credentials enforce separate scopes");

await firstSession.writer.put(key, fact);
const nextSession = await session(alicePath);
const otherSubject = await session(bobPath);
const { results: [recalled] } = await nextSession.reader.recall(vector);
assert(recalled?.kind === "memory" && recalled.key === key && recalled.text === fact.text,
  "A new session must recall the saved fact");
assert.equal((await otherSubject.reader.recall(vector)).results.length, 0, "The fact is private to Alice");
console.log("OK: a new Alice session recalls the fact; Bob cannot");

await nextSession.writer.forget(key);
const afterForget = await session(alicePath);
assert.equal((await afterForget.reader.recall(vector)).results.length, 0, "Forgotten fact must not be recalled");
assert.equal((await afterForget.list()).results.length, 0, "Forgotten fact must not be listed");
console.log("OK: the fact no longer appears in recall or listing");

const first: PreviewDocument = {
  source_id: "fixture-guide", product_version: "1.0", revision: "r1", expected_active: null,
  source_uri: "https://example.invalid/fixture-guide/r1", sharing: "project",
  chunks: [{ excerpt: "Fixture guide: start with one sample.", embedding: vector }],
};
const second: PreviewDocument = {
  ...first, revision: "r2", expected_active: "r1", source_uri: "https://example.invalid/fixture-guide/r2",
  chunks: [{ excerpt: "Fixture guide: start with two samples.", embedding: vector }],
};

async function stage(doc: PreviewDocument) {
  const job = `fixture-guide-${doc.revision}`;
  await nextSession.submit(job, doc);
  assert.equal((await nextSession.run(job)).phase, "staged");
}

async function publish({ source_id, product_version, revision, expected_active }: PreviewDocument) {
  await nextSession.writer.publish({ source_id, product_version, revision, expected_active });
}

async function checkCitation(doc: PreviewDocument) {
  const { results } = await otherSubject.reader.search(doc.product_version, vector);
  assert.equal(results.length, 1, "Only the current revision should be searchable");
  const hit = results[0];
  assert(hit?.kind === "knowledge");
  const { source_id, product_version, revision, source_uri, chunk, text } = hit;
  assert.deepEqual({ source_id, product_version, revision, source_uri, chunk, text }, {
    source_id: doc.source_id, product_version: doc.product_version, revision: doc.revision,
    source_uri: doc.source_uri, chunk: 0, text: doc.chunks[0].excerpt,
  });
  return `${source_uri} (version ${product_version}, revision ${revision}, chunk ${chunk})`;
}

await stage(first);
await publish(first);
await stage(second);
await checkCitation(first);
await publish(second);
console.log(`OK: r2 replaces r1 only after publication; citation ${await checkCitation(second)}`);
