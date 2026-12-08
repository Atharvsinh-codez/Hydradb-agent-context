use super::*;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path as FsPath, PathBuf};

use axum::routing::{delete, get};
use hydradb_graph_slate::{read_txn_remote, remote_read_options, GraphStorageSnapshot};
use slatedb::DbTransaction;

mod jobs;

pub(super) const MAX_DIMENSIONS: usize = 1536;
pub(super) const MAX_ACTIVE_CHUNKS: usize = 512;
pub(super) const MAX_MEMORY_SLOTS: usize = 128;
pub(super) const GUARD_UNAVAILABLE: Error = Error(StatusCode::SERVICE_UNAVAILABLE, "preview_freshness_unavailable");
const AUTH_UNAVAILABLE: Error = Error(StatusCode::SERVICE_UNAVAILABLE, "preview_credentials_unavailable");
pub(super) const PROJECT_PAUSED: Error = Error(StatusCode::SERVICE_UNAVAILABLE, "context_project_paused");

pub(super) struct Preview {
    directory: ObjectStoreNodeDirectory,
    graph_hash: [u8; 32],
    principals_file: PathBuf,
    guard_dir: PathBuf,
    _guard_lock: File,
    pub(super) adapter: Option<Adapter>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Watermark {
    cell: String,
    confirmed: Option<String>,
    pending: Option<String>,
    #[serde(default)]
    pending_change: Option<Change>,
    #[serde(default)]
    memory_floor: Option<String>,
    #[serde(default)]
    knowledge_floor: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Change {
    Memory,
    Knowledge,
    Metadata,
}

#[derive(Clone, Copy)]
pub(super) enum Fence {
    Memory,
    Knowledge,
    Receipt,
}

impl Watermark {
    fn confirm(&mut self) {
        let marker = self.pending.take();
        match self.pending_change.take() {
            Some(Change::Memory) => self.memory_floor = marker.clone(),
            Some(Change::Knowledge) => self.knowledge_floor = marker.clone(),
            Some(Change::Metadata) => {}
            None => {
                self.memory_floor = marker.clone();
                self.knowledge_floor = marker.clone();
            }
        }
        self.confirmed = marker;
    }

    fn floor(&self, kind: Fence) -> Option<&str> {
        match kind {
            Fence::Memory => self.memory_floor.as_deref(),
            Fence::Knowledge => self.knowledge_floor.as_deref(),
            Fence::Receipt => self.confirmed.as_deref(),
        }
    }
}

pub(super) struct ReadProof {
    kind: Fence,
    floor: Option<String>,
}

impl Preview {
    pub(super) fn open(
        directory: ObjectStoreNodeDirectory,
        graph_hash: [u8; 32],
        principals_file: PathBuf,
        guard_dir: PathBuf,
    ) -> crate::Result<Self> {
        let guard_lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(guard_dir.join("preview.lock"))
            .map_err(|_| invalid("preview guard directory is unavailable"))?;
        guard_lock
            .try_lock()
            .map_err(|_| invalid("preview guard directory is already in use"))?;
        let adapter = validate_manifest(&directory, graph_hash, &principals_file)?;
        Ok(Self {
            directory,
            graph_hash,
            principals_file,
            guard_dir,
            _guard_lock: guard_lock,
            adapter,
        })
    }

    pub(super) fn authenticate(&self, hash: &[u8; 32]) -> Result<Option<Arc<Principal>>> {
        let file = bounded_file(&self.principals_file).map_err(|_| AUTH_UNAVAILABLE)?;
        let (principals, _) = parse_config(&self.directory, self.graph_hash, &file, true).map_err(|_| AUTH_UNAVAILABLE)?;
        Ok(lookup(&principals, hash))
    }

    pub(super) fn recheck(&self, hash: &[u8; 32], principal: &Principal) -> Result<()> {
        let current = self
            .authenticate(hash)?
            .ok_or(Error(StatusCode::UNAUTHORIZED, "invalid_credentials"))?;
        if current.project.paused {
            return Err(PROJECT_PAUSED);
        }
        if current.project.prefix != principal.project.prefix
            || current.project.collection != principal.project.collection
            || current.subject != principal.subject
            || current.access != principal.access
            || current.publish_knowledge != principal.publish_knowledge
        {
            return Err(Error(StatusCode::UNAUTHORIZED, "invalid_credentials"));
        }
        Ok(())
    }

    fn watermark_path(&self, project: &Project) -> PathBuf {
        self.guard_dir.join(format!("{}.json", project.id))
    }

    fn watermark(&self, project: &Project) -> Result<Watermark> {
        let water = self.load_watermark(project);
        if water.is_err() {
            ops::freshness(ops::Freshness::GuardUnavailable);
        }
        water
    }

    fn load_watermark(&self, project: &Project) -> Result<Watermark> {
        let path = self.watermark_path(project);
        let bytes = bounded_file(&path).map_err(|_| GUARD_UNAVAILABLE)?;
        let water: Watermark = serde_json::from_slice(&bytes).map_err(|_| GUARD_UNAVAILABLE)?;
        if water.cell != project.cell
            || [&water.confirmed, &water.pending, &water.memory_floor, &water.knowledge_floor]
                .into_iter()
                .filter_map(Option::as_ref)
                .any(|v| parse_hash(v).is_none())
        {
            return Err(GUARD_UNAVAILABLE);
        }
        Ok(water)
    }

    fn save(&self, project: &Project, water: &Watermark) -> Result<()> {
        let temp = self.guard_dir.join(format!(".{}.{}.tmp", project.id, random_id()?));
        let target = self.watermark_path(project);
        let wrote = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new().write(true).create_new(true).open(&temp)?;
            serde_json::to_writer(&mut file, water)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            fs::rename(&temp, target)?;
            File::open(&self.guard_dir)?.sync_all()
        })();
        if wrote.is_err() {
            let _ = fs::remove_file(&temp);
            ops::freshness(ops::Freshness::GuardUnavailable);
            return Err(GUARD_UNAVAILABLE);
        }
        Ok(())
    }

    pub(super) async fn begin(&self, project: &Project, txn: &DbTransaction, has_binding: bool) -> Result<()> {
        let mut watermark = self.watermark(project)?;
        let marker = read_txn_remote(txn, &marker_key(project)).await?;
        if let Some(pending) = &watermark.pending {
            if marker.as_deref() == Some(pending.as_bytes()) {
                watermark.confirm();
                self.save(project, &watermark)?;
                ops::freshness(ops::Freshness::IntentRecovered);
            }
        }
        if marker.as_deref() != watermark.confirmed.as_deref().map(str::as_bytes) || (marker.is_none() && has_binding) {
            ops::freshness(ops::Freshness::SnapshotMismatch);
            return Err(GUARD_UNAVAILABLE);
        }
        Ok(())
    }

    pub(super) async fn commit(&self, project: &Project, txn: DbTransaction, change: Change) -> Result<()> {
        let mut watermark = self.watermark(project)?;
        let marker = random_id()?;
        txn.put(marker_key(project).as_bytes(), marker.as_bytes())?;
        watermark.pending = Some(marker);
        watermark.pending_change = Some(change);
        self.save(project, &watermark)?;
        hydradb_graph_slate::commit_txn_strict(txn, true).await?;
        watermark.confirm();
        self.save(project, &watermark)
    }

    pub(super) async fn prove_snapshot(
        &self,
        project: &Project,
        snapshot: &GraphStorageSnapshot,
        kind: Fence,
    ) -> Result<Option<ReadProof>> {
        let marker = snapshot
            .get_with_options(marker_key(project).as_bytes(), &remote_read_options())
            .await?;
        let watermark = self.watermark(project)?;
        if marker.as_deref() != watermark.confirmed.as_deref().map(str::as_bytes)
            || (marker.is_none()
                && snapshot
                    .get_with_options(project.binding_key().as_bytes(), &remote_read_options())
                    .await?
                    .is_some())
        {
            ops::freshness(ops::Freshness::SnapshotMismatch);
            return Ok(None);
        }
        Ok(Some(ReadProof {
            kind,
            floor: watermark.floor(kind).map(str::to_owned),
        }))
    }

    pub(super) fn verify_read(&self, project: &Project, proof: ReadProof) -> Result<()> {
        let watermark = self.watermark(project)?;
        if watermark.floor(proof.kind) != proof.floor.as_deref() {
            return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "visibility_changed_retry"));
        }
        Ok(())
    }
}

pub(super) fn validate_manifest(
    directory: &ObjectStoreNodeDirectory,
    graph_hash: [u8; 32],
    path: &FsPath,
) -> crate::Result<Option<Adapter>> {
    let file = bounded_file(path).map_err(|_| invalid("preview principal file is unavailable"))?;
    let (_, config) = parse_config(directory, graph_hash, &file, true)?;
    config.map(Adapter::new).transpose()
}

fn marker_key(project: &Project) -> String {
    format!("{}preview/watermark", project.prefix)
}

fn random_id() -> Result<String> {
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(|_| GUARD_UNAVAILABLE)?;
    use std::fmt::Write as _;
    let mut id = String::with_capacity(64);
    for byte in random {
        let _ = write!(id, "{byte:02x}");
    }
    Ok(id)
}

fn bounded_file(path: &FsPath) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take((MAX_BODY + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BODY {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "file is too large"));
    }
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AdapterConfig {
    endpoint: String,
    token_file: Option<PathBuf>,
}

pub(super) struct Adapter {
    endpoint: reqwest::Url,
    token_file: Option<PathBuf>,
    client: reqwest::Client,
}

impl Adapter {
    fn new(config: AdapterConfig) -> crate::Result<Self> {
        let endpoint = reqwest::Url::parse(&config.endpoint).map_err(|_| invalid("invalid embedding adapter endpoint"))?;
        let local = matches!(endpoint.host_str(), Some("127.0.0.1" | "[::1]"));
        if !(endpoint.scheme() == "https" || endpoint.scheme() == "http" && local)
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(invalid("embedding adapter requires HTTPS or literal loopback HTTP"));
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| invalid("embedding adapter client could not start"))?;
        Ok(Self {
            endpoint,
            token_file: config.token_file,
            client,
        })
    }

    async fn embed(&self, project: &Project, texts: &[&str]) -> Result<Vec<Vec<f64>>> {
        const PROVIDER: Error = Error(StatusCode::BAD_GATEWAY, "embedding_provider_unavailable");
        let mut request = self.client.post(self.endpoint.clone()).json(&serde_json::json!({
            "model": project.collection.model,
            "dimensions": project.collection.dimension,
            "input": texts,
            "encoding_format": "float",
        }));
        if let Some(path) = &self.token_file {
            let bytes = bounded_file(path).map_err(|_| PROVIDER)?;
            let token = std::str::from_utf8(&bytes).map_err(|_| PROVIDER)?.trim();
            if token.is_empty() || token.len() > 4096 || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(PROVIDER);
            }
            request = request.bearer_auth(token);
        }
        let mut response = request
            .send()
            .await
            .map_err(|_| PROVIDER)?
            .error_for_status()
            .map_err(|_| PROVIDER)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| PROVIDER)? {
            if bytes.len() + chunk.len() > 4 * MAX_BODY {
                return Err(PROVIDER);
            }
            bytes.extend_from_slice(&chunk);
        }
        #[derive(Deserialize)]
        struct Item {
            index: usize,
            embedding: Vec<f64>,
        }
        #[derive(Deserialize)]
        struct Embeddings {
            data: Vec<Item>,
        }
        let mut data = serde_json::from_slice::<Embeddings>(&bytes).map_err(|_| PROVIDER)?.data;
        data.sort_unstable_by_key(|item| item.index);
        if data.len() != texts.len() {
            return Err(PROVIDER);
        }
        for (i, item) in data.iter().enumerate() {
            if item.index != i || validate_embedding(project, &project.collection.model, &item.embedding).is_err() {
                return Err(PROVIDER);
            }
        }
        Ok(data.into_iter().map(|item| item.embedding).collect())
    }
}

pub(super) fn routes(search: Router<Arc<Context>>, writes: Router<Arc<Context>>) -> (Router<Arc<Context>>, Router<Arc<Context>>) {
    (
        search
            .route("/v1/memories", get(list))
            .route("/v1/context/export", post(export))
            .route("/v1/knowledge/jobs/{id}", get(jobs::status)),
        writes
            .route("/v1/memories", delete(delete_memories))
            .route("/v1/knowledge/jobs/{id}", axum::routing::put(jobs::submit))
            .route("/v1/knowledge/jobs/{id}/run", post(jobs::run))
            .route("/v1/knowledge/sources/{version}/{source}", delete(jobs::delete)),
    )
}

async fn export(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Extension(deadline): Extension<Instant>,
    Json(input): Json<storage::ExportInput>,
) -> Result<Response> {
    state.export_context(&principal, input, deadline).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForgetAll {
    confirm: bool,
}

async fn delete_memories(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Json(input): Json<ForgetAll>,
) -> Result<Response> {
    if !input.confirm {
        return Err(Error::bad("memory_delete_confirmation_required"));
    }
    let deleted = state.delete_memories(&principal).await?;
    bounded_response(&serde_json::json!({ "deleted": deleted }))
}

async fn list(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Extension(deadline): Extension<Instant>,
    axum::extract::Query(query): axum::extract::Query<storage::ListInput>,
) -> Result<Response> {
    state.list_memory(&principal, query, deadline).await
}
