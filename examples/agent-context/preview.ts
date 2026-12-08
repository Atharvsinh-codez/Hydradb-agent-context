import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { ContextClient, type TransportOptions } from "./quickstart.ts";

export type Bundle = { project: string; subject: string; model: string; dimension: number; read: string; write: string };
export type PreviewDocument = {
  source_id: string;
  product_version: string;
  revision: string;
  expected_active: string | null;
  source_uri: string;
  readers?: string[];
  sharing?: "project";
  chunks: { excerpt: string; embedding?: number[] }[];
};
type Job = { id: string; source_id: string; product_version: string; revision: string; phase: "pending" | "running" | "retryable" | "staged"; attempts: number };
type MemoryPage = {
  results: { kind: "memory"; text: string; key: string; source: string; expires_at_ms: number | null }[];
  next_after: string | null;
};
type ChunkCursor = { revision: string; chunk: number };
type ExportInput = { kind: "memory"; after?: string }
  | { kind: "knowledge"; product_version: string; source_id: string; after?: ChunkCursor };
type ExportRecord = { text: string; model: string; embedding_encoding: "f64be_hex"; embedding: string }
  & ({ kind: "memory"; key: string; source: string; expires_at_ms: number | null }
    | { kind: "knowledge"; source_id: string; source_uri: string; product_version: string; revision: string; chunk: number });

export function decodeExportVector(record: ExportRecord): number[] {
  if (record.embedding_encoding !== "f64be_hex" || !/^(?:[0-9a-f]{16})+$/.test(record.embedding)) {
    throw new Error("Invalid exported vector");
  }
  const bytes = Buffer.from(record.embedding, "hex");
  return Array.from({ length: bytes.length / 8 }, (_, i) => bytes.readDoubleBE(i * 8));
}

export class PreviewClient {
  reader: ContextClient;
  writer: ContextClient;
  private model: string;

  constructor(url: string, bundle: Bundle, transport?: TransportOptions) {
    this.reader = new ContextClient(url, bundle.read, bundle.model, transport);
    this.writer = new ContextClient(url, bundle.write, bundle.model, transport);
    this.model = bundle.model;
  }

  list(after?: string, limit = 8) {
    const query = new URLSearchParams({ limit: String(limit) });
    if (after !== undefined) query.set("after", after);
    return this.reader.request<MemoryPage>(`/v1/memories?${query}`, "GET");
  }

  submit(id: string, document: PreviewDocument) {
    return this.writer.request<Job>(`/v1/knowledge/jobs/${encodeURIComponent(id)}`, "PUT", { ...document, model: this.model });
  }

  run(id: string) {
    return this.writer.request<Job>(`/v1/knowledge/jobs/${encodeURIComponent(id)}/run`, "POST");
  }

  status(id: string) {
    return this.reader.request<Job>(`/v1/knowledge/jobs/${encodeURIComponent(id)}`, "GET");
  }

  deleteSource(version: string, source: string) {
    return this.writer.request<void>(`/v1/knowledge/sources/${encodeURIComponent(version)}/${encodeURIComponent(source)}`, "DELETE");
  }

  export(input: ExportInput) {
    return this.reader.request<{ record: ExportRecord | null; next_after: ChunkCursor | string | null }>("/v1/context/export", "POST", input);
  }

  forgetAll() {
    return this.writer.request<{ deleted: number }>("/v1/memories", "DELETE", { confirm: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [bundlePath, inputPath] = process.argv.slice(2);
  const url = process.env.HYDRADB_URL;
  if (!bundlePath || !inputPath || !url) throw new Error("Set HYDRADB_URL and pass PRIVATE_BUNDLE INPUT_JSON");
  const client = new PreviewClient(url, JSON.parse(await readFile(bundlePath, "utf8")), {
    allowLoopbackHttp: process.env.HYDRADB_ALLOW_LOOPBACK_HTTP === "true",
  });
  const input: {
    memory: { key: string; text: string; source: string; embedding: number[] };
    job_id: string; document: PreviewDocument; query_embedding: number[];
  } = JSON.parse(await readFile(inputPath, "utf8"));
  const { key, ...fact } = input.memory;
  await client.writer.put(key, fact);
  const recalled = await client.reader.recall(input.query_embedding);
  await client.writer.forget(key);
  const forgotten = await client.reader.recall(input.query_embedding);
  await client.submit(input.job_id, input.document);
  await client.run(input.job_id);
  const { source_id, product_version, revision, expected_active } = input.document;
  await client.writer.publish({ source_id, product_version, revision, expected_active });
  const knowledge = await client.reader.search(input.document.product_version, input.query_embedding);
  console.log(JSON.stringify({ recalled, forgotten, knowledge }, null, 2));
}
