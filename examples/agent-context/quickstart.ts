import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";

type Embedding = number[];
type Result = { text: string; score: number } & (
  { kind: "memory"; key: string; source: string; expires_at_ms: number | null }
  | { kind: "knowledge"; source_id: string; source_uri: string; product_version: string; revision: string; chunk: number }
);

export class ContextClient {
  private url: string;
  private credential: string;
  private model: string;

  constructor(url: string, credential: string, model: string) {
    this.url = url;
    this.credential = credential;
    this.model = model;
  }

  async request<T>(path: string, method: string, body?: unknown): Promise<T> {
    const response = await fetch(new URL(path, this.url), {
      method,
      headers: {
        Authorization: `Bearer ${this.credential}`,
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(15_000),
    });
    if (!response.ok) {
      const failure = await response.json().catch(() => null);
      throw new ContextHttpError(response.status, failure?.error);
    }
    return response.status === 204 ? undefined as T : response.json();
  }

  put(key: string, fact: { text: string; source: string; embedding: Embedding; expires_at_ms?: number }) {
    return this.request<void>(`/v1/memories/${encodeURIComponent(key)}`, "PUT", { ...fact, model: this.model });
  }

  forget(key: string) {
    return this.request<void>(`/v1/memories/${encodeURIComponent(key)}`, "DELETE");
  }

  recall(embedding: Embedding, top_k = 5) {
    return this.request<{ results: Result[] }>("/v1/memories:recall", "POST", { model: this.model, embedding, top_k });
  }

  ingest(document: {
    source_id: string; source_uri: string; product_version: string; revision: string;
    chunks: { excerpt: string; embedding: Embedding }[];
  }) {
    return this.request<void>("/v1/knowledge/ingest", "POST", { ...document, model: this.model });
  }

  publish(revision: { source_id: string; product_version: string; revision: string; expected_active: string | null }) {
    return this.request<void>("/v1/knowledge/publish", "POST", revision);
  }

  search(product_version: string, embedding: Embedding, top_k = 5) {
    return this.request<{ results: Result[] }>("/v1/knowledge/search", "POST", { model: this.model, embedding, top_k, product_version });
  }
}

export class ContextHttpError extends Error {
  status: number;
  code?: string;

  constructor(status: number, code?: string) {
    super(`HydraDB context HTTP ${status}${code ? `: ${code}` : ""}`);
    this.status = status;
    this.code = code;
  }
}

type Input = {
  model: string;
  memory: { key: string; text: string; correction: string; source: string; embedding: Embedding; corrected_embedding: Embedding };
  document: Parameters<ContextClient["ingest"]>[0];
  query_embedding: Embedding;
};

export async function memoryWorkflow(url: string, verifiedSubjectCredential: string, input: Input) {
  const { key, text, correction, source, embedding, corrected_embedding } = input.memory;
  const existingSession = new ContextClient(url, verifiedSubjectCredential, input.model);
  await existingSession.put(key, { text, source, embedding });
  const newSession = new ContextClient(url, verifiedSubjectCredential, input.model);
  const recalled = await newSession.recall(input.query_embedding);
  await newSession.put(key, { text: correction, source, embedding: corrected_embedding });
  const corrected = await newSession.recall(input.query_embedding);
  await newSession.forget(key);
  const forgotten = await newSession.recall(input.query_embedding);
  return { recalled, corrected, forgotten };
}

export async function knowledgeWorkflow(url: string, publisherCredential: string, verifiedSubjectCredential: string, input: Input) {
  const publisher = new ContextClient(url, publisherCredential, input.model);
  const reader = new ContextClient(url, verifiedSubjectCredential, input.model);
  const { product_version, source_id, revision } = input.document;
  await publisher.ingest(input.document);
  await publisher.publish({ product_version, source_id, revision, expected_active: null });
  return reader.search(product_version, input.query_embedding);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [file] = process.argv.slice(2);
  const { HYDRADB_URL, HYDRADB_SUBJECT_TOKEN, HYDRADB_PUBLISHER_TOKEN } = process.env;
  if (!file || !HYDRADB_URL || !HYDRADB_SUBJECT_TOKEN || !HYDRADB_PUBLISHER_TOKEN) {
    throw new Error("Supply input.json and HYDRADB_URL, HYDRADB_SUBJECT_TOKEN, HYDRADB_PUBLISHER_TOKEN");
  }
  const input: Input = JSON.parse(await readFile(file, "utf8"));
  console.log(JSON.stringify({
    memory: await memoryWorkflow(HYDRADB_URL, HYDRADB_SUBJECT_TOKEN, input),
    knowledge: await knowledgeWorkflow(HYDRADB_URL, HYDRADB_PUBLISHER_TOKEN, HYDRADB_SUBJECT_TOKEN, input),
  }, null, 2));
}
