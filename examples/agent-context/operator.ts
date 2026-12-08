import { createHash, randomBytes } from "node:crypto";
import { mkdir, open, readFile, rename, rmdir, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";

type Key = { subject: string; access: "read" | "write"; token_sha256: string; publish_knowledge?: boolean };
type Project = { project: string; cell: string; model: string; dimension: number; principals: Key[]; paused?: boolean };
type Manifest = { projects: Project[]; embedding_adapter?: { endpoint: string; token_file?: string } };

const [file, guards, command, ...args] = process.argv.slice(2);
if (!file || !guards || !command) throw new Error("Usage: operator.ts MANIFEST GUARD_DIR init|invite|grant|rotate|revoke|pause|resume …");
const id = (s: string | undefined) => !!s && s !== "." && s !== ".." && /^[A-Za-z0-9_.-]{1,96}$/.test(s);

async function writeNew(path: string, value: unknown) {
  const fd = await open(path, "wx", 0o600);
  try {
    await fd.writeFile(`${JSON.stringify(value, null, 2)}\n`);
    await fd.sync();
  } finally {
    await fd.close();
  }
}

async function syncDirectory(path: string) {
  const fd = await open(path, "r");
  try { await fd.sync(); }
  finally { await fd.close(); }
}

async function replaceManifest(value: Manifest) {
  const temp = `${file}.${randomBytes(12).toString("hex")}.tmp`;
  try {
    await writeNew(temp, value);
    await rename(temp, file);
    await syncDirectory(dirname(file));
  } finally {
    await unlink(temp).catch(() => {});
  }
}

async function issue(project: Project, subject: string, bundle: string, publisher: boolean) {
  const token = () => randomBytes(32).toString("base64url");
  const read = token(), write = token();
  const digest = (value: string) => createHash("sha256").update(value).digest("hex");
  await writeNew(bundle, { project: project.project, subject, model: project.model, dimension: project.dimension, read, write });
  await syncDirectory(dirname(bundle));
  project.principals = project.principals.filter(key => key.subject !== subject);
  project.principals.push(
    { subject, access: "read", token_sha256: digest(read) },
    { subject, access: "write", token_sha256: digest(write), ...(publisher ? { publish_knowledge: true } : {}) },
  );
}

if (command === "init") {
  if (args.length > 2) throw new Error("init [embedding-endpoint] [provider-token-file]");
  const [endpoint, token_file] = args;
  await mkdir(guards, { mode: 0o700 });
  await writeNew(file, { projects: [], ...(endpoint ? { embedding_adapter: { endpoint, token_file } } : {}) });
  await syncDirectory(dirname(file));
} else {
  const lock = `${file}.operator-lock`;
  await mkdir(lock, { mode: 0o700 });
  try {
    const manifest: Manifest = JSON.parse(await readFile(file, "utf8"));
    const [projectId] = args;
    if (!id(projectId)) throw new Error("Invalid project ID");
    const project = manifest.projects.find(value => value.project === projectId);
    if (command === "invite") {
      const [, cell, model, dimension, subject, bundle, publisher] = args;
      const dim = Number(dimension);
      if (project || manifest.projects.length >= 32 || !id(cell) || !id(subject) || !bundle || !model
          || !/^[A-Za-z0-9_.:/-]{1,128}$/.test(model) || !Number.isInteger(dim) || dim < 1 || dim > 1536
          || (publisher !== undefined && publisher !== "publisher") || args.length > 7
          || manifest.projects.some(other => other.cell === cell)) {
        throw new Error("invite PROJECT CELL MODEL DIMENSION SUBJECT PRIVATE_BUNDLE [publisher]; project and cell must be unused");
      }
      const invited: Project = { project: projectId, cell, model, dimension: dim, principals: [] };
      await writeNew(join(guards, `${projectId}.json`), { cell, confirmed: null, pending: null });
      await syncDirectory(guards);
      await issue(invited, subject, bundle, publisher === "publisher");
      manifest.projects.push(invited);
    } else if (command === "pause" || command === "resume") {
      if (!project || args.length !== 1) throw new Error(`${command} PROJECT`);
      project.paused = command === "pause";
    } else {
      const [, subject, bundle, publisher] = args;
      if (!project || !id(subject)) throw new Error("Unknown project or invalid subject");
      const existing = project.principals.filter(key => key.subject === subject);
      if (command === "grant") {
        if (existing.length || !bundle || (publisher !== undefined && publisher !== "publisher") || args.length > 4
            || manifest.projects.reduce((sum, p) => sum + p.principals.length, 0) > 254) {
          throw new Error("grant PROJECT NEW_SUBJECT PRIVATE_BUNDLE [publisher]");
        }
        await issue(project, subject, bundle, publisher === "publisher");
      } else if (command === "rotate") {
        if (!existing.length || !bundle || args.length !== 3) throw new Error("rotate PROJECT SUBJECT NEW_PRIVATE_BUNDLE");
        await issue(project, subject, bundle, existing.some(key => key.publish_knowledge));
      } else if (command === "revoke") {
        if (args.length !== 2) throw new Error("revoke PROJECT SUBJECT");
        project.principals = project.principals.filter(key => key.subject !== subject);
      } else {
        throw new Error("Unknown operator command");
      }
    }
    await replaceManifest(manifest);
  } finally {
    await rmdir(lock);
  }
}
