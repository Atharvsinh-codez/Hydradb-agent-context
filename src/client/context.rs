mod ops;
mod preview;
mod storage;

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Extension, Path, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tokio::time::{timeout_at, Instant};

use crate::{ObjectStoreNodeDirectory, ScopedRoutedGraphCluster};

const MAX_BODY: usize = 1024 * 1024;
const MAX_RESPONSE: usize = 64 * 1024;
const MAX_DIMENSION: usize = 4096;
const MAX_TOP_K: usize = 32;
const MAX_TEXT: usize = 4096;
const MAX_SOURCE: usize = 2048;
const MAX_CHUNKS: usize = 64;
const SEARCH_TIMEOUT: Duration = Duration::from_secs(2);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectConfig {
    project: String,
    cell: String,
    model: String,
    dimension: usize,
    principals: Vec<PrincipalConfig>,
    #[serde(default)]
    paused: bool,
    subject_ids: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrincipalConfig {
    subject: String,
    token_sha256: String,
    #[serde(default)]
    publish_knowledge: bool,
    access: Option<Access>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Access {
    Read,
    Write,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    projects: Vec<ProjectConfig>,
    embedding_adapter: Option<preview::AdapterConfig>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Collection {
    model: String,
    dimension: usize,
}

struct Project {
    id: String,
    cell: String,
    prefix: String,
    collection: Collection,
    paused: bool,
    subject_ids: HashSet<String>,
}

struct Principal {
    project: Arc<Project>,
    subject: String,
    publish_knowledge: bool,
    access: Option<Access>,
}

type Principals = Vec<([u8; 32], Arc<Principal>)>;

struct Context {
    node: Arc<ScopedRoutedGraphCluster>,
    principals: Principals,
    admission: Arc<Semaphore>,
    preview: Option<preview::Preview>,
}

fn invalid(reason: &str) -> crate::GraphError {
    crate::GraphError::CorruptValue {
        key: "agent_context_config".to_owned(),
        reason: reason.to_owned(),
    }
}

/// Builds the staging routes for the public HTTP listener. The trusted file
/// maps independently generated bearer-token hashes to project and subject.
pub fn agent_context_routes(
    node: Arc<ScopedRoutedGraphCluster>,
    directory: &ObjectStoreNodeDirectory,
    graph_token: &str,
    config: &[u8],
) -> crate::Result<Router> {
    let (principals, adapter) = parse_config(directory, Sha256::digest(graph_token.as_bytes()).into(), config, false)?;
    if adapter.is_some() {
        return Err(invalid("embedding adapter requires preview mode"));
    }
    Ok(routes(node, principals, None))
}

pub fn agent_context_preview_routes(
    node: Arc<ScopedRoutedGraphCluster>,
    directory: &ObjectStoreNodeDirectory,
    graph_token: &str,
    principals_file: PathBuf,
    guard_dir: PathBuf,
) -> crate::Result<Router> {
    let preview = preview::Preview::open(
        directory.clone(),
        Sha256::digest(graph_token.as_bytes()).into(),
        principals_file,
        guard_dir,
    )?;
    Ok(routes(node, Vec::new(), Some(preview)))
}

pub fn validate_agent_context_preview_manifest(
    directory: &ObjectStoreNodeDirectory,
    graph_token: &str,
    path: &std::path::Path,
) -> crate::Result<()> {
    preview::validate_manifest(directory, Sha256::digest(graph_token.as_bytes()).into(), path).map(|_| ())
}

fn parse_config(
    directory: &ObjectStoreNodeDirectory,
    graph_hash: [u8; 32],
    config: &[u8],
    preview: bool,
) -> crate::Result<(Principals, Option<preview::AdapterConfig>)> {
    if config.len() > MAX_BODY {
        return Err(invalid("principal file too large"));
    }
    let config: Config = serde_json::from_slice(config).map_err(|_| invalid("invalid principal file schema"))?;
    if (!preview && config.projects.is_empty()) || config.projects.len() > 32 {
        return Err(invalid("invalid context project count"));
    }
    let mut hashes = HashSet::from([graph_hash]);
    let mut projects = HashSet::new();
    let mut cells = HashSet::new();
    let mut principals = Vec::new();
    for config in config.projects {
        let subject_ids = match (preview, config.subject_ids) {
            (false, None) => HashSet::new(),
            (true, Some(ids)) if !ids.is_empty() && ids.len() <= 1024 => {
                let mut reserved = HashSet::with_capacity(ids.len());
                for id in ids {
                    if !identifier(&id) || !reserved.insert(id) {
                        return Err(invalid("invalid or duplicate reserved subject"));
                    }
                }
                reserved
            }
            _ => return Err(invalid("invalid subject identity inventory")),
        };
        if !identifier(&config.project)
            || !projects.insert(config.project.clone())
            || !cells.insert(config.cell.clone())
            || !directory.contains_cell(&config.cell).unwrap_or(false)
            || !model_id(&config.model)
            || !(1..=if preview { preview::MAX_DIMENSIONS } else { MAX_DIMENSION }).contains(&config.dimension)
            || (!preview && config.principals.is_empty())
            || (!preview && config.paused)
            || principals.len() + config.principals.len() > 256
        {
            return Err(invalid(
                "invalid or duplicate project/cell, embedding model/dimension, or principal count",
            ));
        }
        let prefix = format!(
            "{}context/v1/{}/",
            hydradb_graph_slate::keys::cell_prefix(&config.cell),
            config.project
        );
        let project = Arc::new(Project {
            id: config.project,
            cell: config.cell,
            prefix,
            collection: Collection {
                model: config.model,
                dimension: config.dimension,
            },
            paused: config.paused,
            subject_ids,
        });
        for entry in config.principals {
            let hash = parse_hash(&entry.token_sha256).ok_or_else(|| invalid("invalid token digest"))?;
            if !identifier(&entry.subject)
                || !hashes.insert(hash)
                || (preview
                    && (!project.subject_ids.contains(&entry.subject)
                        || entry.access.is_none()
                        || entry.publish_knowledge && entry.access != Some(Access::Write)))
                || (!preview && entry.access.is_some())
            {
                return Err(invalid("invalid subject or duplicate credential"));
            }
            principals.push((
                hash,
                Arc::new(Principal {
                    project: Arc::clone(&project),
                    subject: entry.subject,
                    publish_knowledge: entry.publish_knowledge,
                    access: entry.access,
                }),
            ));
        }
    }
    Ok((principals, config.embedding_adapter))
}

fn routes(node: Arc<ScopedRoutedGraphCluster>, principals: Principals, preview: Option<preview::Preview>) -> Router {
    ops::initialize();
    let state = Arc::new(Context {
        node,
        principals,
        admission: Arc::new(Semaphore::new(8)),
        preview,
    });
    let mut search = Router::new()
        .route("/v1/memories:recall", post(recall))
        .route("/v1/knowledge/search", post(search));
    let mut writes = Router::new()
        .route("/v1/memories/{key}", put(put_memory).delete(delete_memory))
        .route("/v1/knowledge/publish", post(publish));
    if state.preview.is_some() {
        (search, writes) = preview::routes(search, writes);
    } else {
        writes = writes.route("/v1/knowledge/ingest", post(ingest));
    }
    search
        .layer(middleware::from_fn_with_state(
            (Arc::clone(&state), SEARCH_TIMEOUT, Access::Read),
            guard,
        ))
        .merge(writes.layer(middleware::from_fn_with_state(
            (Arc::clone(&state), WRITE_TIMEOUT, Access::Write),
            guard,
        )))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(state)
}

fn parse_hash(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(hash)
}

#[derive(Debug)]
struct Error(StatusCode, &'static str);

impl Error {
    const fn bad(code: &'static str) -> Self {
        Self(StatusCode::BAD_REQUEST, code)
    }

    const fn capacity(code: &'static str) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, code)
    }

    const fn conflict(code: &'static str) -> Self {
        Self(StatusCode::CONFLICT, code)
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(serde_json::json!({"error": self.1}))).into_response();
        response.extensions_mut().insert(ops::ErrorCode(self.1));
        response
    }
}

impl From<crate::GraphError> for Error {
    fn from(error: crate::GraphError) -> Self {
        tracing::warn!(error.class = error.class(), "agent context storage operation failed");
        Self(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
    }
}

impl From<slatedb::Error> for Error {
    fn from(error: slatedb::Error) -> Self {
        Self::from(crate::GraphError::from(error))
    }
}

type Result<T> = std::result::Result<T, Error>;
const CORRUPT: Error = Error(StatusCode::INTERNAL_SERVER_ERROR, "invalid_stored_context");
const TIMEOUT: Error = Error(StatusCode::GATEWAY_TIMEOUT, "context_timeout");

fn lookup(principals: &Principals, hash: &[u8; 32]) -> Option<Arc<Principal>> {
    let mut matched = None;
    for (candidate, principal) in principals {
        if bool::from(candidate.ct_eq(hash)) {
            matched = Some(Arc::clone(principal));
        }
    }
    matched
}

async fn guard(State((state, budget, required)): State<(Arc<Context>, Duration, Access)>, mut request: Request, next: Next) -> Response {
    let sample = ops::RequestSample::start(&request);
    let mut headers = request.headers().get_all(header::AUTHORIZATION).iter();
    let token = headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .and_then(|(scheme, token)| scheme.eq_ignore_ascii_case("bearer").then_some(token))
        .filter(|token| (32..=512).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()));
    let hash = token
        .filter(|_| headers.next().is_none())
        .map(|token| Sha256::digest(token.as_bytes()).into());
    let authenticated = match (&state.preview, &hash) {
        (Some(preview), Some(hash)) => preview.authenticate(hash),
        (None, Some(hash)) => Ok(lookup(&state.principals, hash)),
        (_, None) => Ok(None),
    };
    let mut response = match authenticated {
        Err(error) => error.into_response(),
        Ok(principal) => match principal {
            None => {
                let mut response = Error(StatusCode::UNAUTHORIZED, "invalid_credentials").into_response();
                response
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Bearer"));
                response
            }
            Some(principal) if principal.project.paused => preview::PROJECT_PAUSED.into_response(),
            Some(principal) if principal.access.is_some_and(|access| access != required) => {
                Error(StatusCode::FORBIDDEN, "credential_access_forbidden").into_response()
            }
            Some(principal) => match Arc::clone(&state.admission).try_acquire_owned() {
                Err(_) => Error(StatusCode::SERVICE_UNAVAILABLE, "context_busy").into_response(),
                Ok(_permit) => {
                    let _admitted = ops::InFlight::enter();
                    let deadline = Instant::now() + budget;
                    let validated = Arc::clone(&principal);
                    request.extensions_mut().insert(principal);
                    request.extensions_mut().insert(deadline);
                    let result = timeout_at(deadline, next.run(request)).await;
                    match result {
                        Ok(response) if response.status().is_success() && state.preview.is_some() => {
                            match state.preview.as_ref().unwrap().recheck(hash.as_ref().unwrap(), &validated) {
                                Ok(()) if Instant::now() < deadline => response,
                                Ok(()) => TIMEOUT.into_response(),
                                Err(error) => error.into_response(),
                            }
                        }
                        Ok(response) if Instant::now() < deadline => response,
                        _ => TIMEOUT.into_response(),
                    }
                }
            },
        },
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    sample.finish(&response);
    response
}

pub fn append_agent_context_metrics(output: &mut String) {
    ops::append(output);
}

fn bounded_response(value: &impl Serialize) -> Result<Response> {
    let bytes = serde_json::to_vec(value).map_err(|_| CORRUPT)?;
    if bytes.len() > MAX_RESPONSE {
        return Err(Error::capacity("response_bytes_limit"));
    }
    Ok(([(header::CONTENT_TYPE, "application/json")], Body::from(bytes)).into_response())
}

fn identifier(s: &str) -> bool {
    s != "." && s != ".." && (1..=96).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn model_id(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
}

fn require_id(s: &str) -> Result<()> {
    if identifier(s) {
        Ok(())
    } else {
        Err(Error::bad("invalid_identifier"))
    }
}

fn validate_text(s: &str, max: usize) -> Result<()> {
    if s.len() > max {
        Err(Error::capacity("text_bytes_limit"))
    } else if s.trim().is_empty() {
        Err(Error::bad("empty_text"))
    } else {
        Ok(())
    }
}

fn now_ms() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| duration.as_millis().try_into().ok())
        .ok_or(Error(StatusCode::SERVICE_UNAVAILABLE, "clock_unavailable"))
}

fn validate_embedding(project: &Project, model: &str, embedding: &[f64]) -> Result<()> {
    if model != project.collection.model {
        return Err(Error::bad("embedding_model_mismatch"));
    }
    if embedding.len() != project.collection.dimension {
        return Err(Error::bad("embedding_dimension_mismatch"));
    }
    storage::norm_parts(embedding).ok_or(Error::bad("invalid_embedding"))?;
    Ok(())
}

fn require_publisher(principal: &Principal) -> Result<()> {
    if principal.publish_knowledge {
        Ok(())
    } else {
        Err(Error(StatusCode::FORBIDDEN, "knowledge_publish_forbidden"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryInput {
    text: String,
    source: String,
    expires_at_ms: Option<u64>,
    model: String,
    embedding: Vec<f64>,
}

async fn put_memory(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path(key): Path<String>,
    Json(input): Json<MemoryInput>,
) -> Result<StatusCode> {
    require_id(&key)?;
    validate_text(&input.text, MAX_TEXT)?;
    validate_text(&input.source, MAX_SOURCE)?;
    validate_embedding(&principal.project, &input.model, &input.embedding)?;
    let record = storage::Record::new(
        input.text,
        storage::Evidence::Memory {
            key,
            source: input.source,
            expires_at_ms: input.expires_at_ms,
        },
        input.embedding,
    );
    state.put_memory(&principal, record).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_memory(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path(key): Path<String>,
) -> Result<StatusCode> {
    require_id(&key)?;
    state.delete_memory(&principal, &key).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecallInput {
    model: String,
    embedding: Vec<f64>,
    top_k: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchInput {
    product_version: String,
    model: String,
    embedding: Vec<f64>,
    top_k: usize,
}

async fn recall(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Extension(deadline): Extension<Instant>,
    Json(input): Json<RecallInput>,
) -> Result<Response> {
    validate_query(&principal.project, &input.model, &input.embedding, input.top_k)?;
    state
        .retrieve(
            &principal.project,
            storage::Visibility::Memory(&principal.subject),
            input.embedding,
            input.top_k,
            deadline,
        )
        .await
}

async fn search(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Extension(deadline): Extension<Instant>,
    Json(input): Json<SearchInput>,
) -> Result<Response> {
    require_id(&input.product_version)?;
    validate_query(&principal.project, &input.model, &input.embedding, input.top_k)?;
    state
        .retrieve(
            &principal.project,
            storage::Visibility::Knowledge(&input.product_version, &principal.subject),
            input.embedding,
            input.top_k,
            deadline,
        )
        .await
}

fn validate_query(project: &Project, model: &str, embedding: &[f64], top_k: usize) -> Result<()> {
    if !(1..=MAX_TOP_K).contains(&top_k) {
        return Err(Error::capacity("top_k_limit"));
    }
    validate_embedding(project, model, embedding)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IngestInput {
    product_version: String,
    source_id: String,
    revision: String,
    source_uri: String,
    model: String,
    chunks: Vec<ChunkInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChunkInput {
    excerpt: String,
    embedding: Vec<f64>,
}

async fn ingest(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Json(input): Json<IngestInput>,
) -> Result<StatusCode> {
    require_publisher(&principal)?;
    require_id(&input.product_version)?;
    require_id(&input.source_id)?;
    require_id(&input.revision)?;
    validate_text(&input.source_uri, MAX_SOURCE)?;
    if !(1..=MAX_CHUNKS).contains(&input.chunks.len()) {
        return Err(Error::capacity("chunk_count_limit"));
    }
    let mut records = Vec::with_capacity(input.chunks.len());
    for (chunk, data) in input.chunks.into_iter().enumerate() {
        validate_text(&data.excerpt, MAX_TEXT)?;
        validate_embedding(&principal.project, &input.model, &data.embedding)?;
        records.push(storage::Record::new(
            data.excerpt,
            storage::Evidence::Knowledge {
                source_id: input.source_id.clone(),
                source_uri: input.source_uri.clone(),
                product_version: input.product_version.clone(),
                revision: input.revision.clone(),
                chunk,
            },
            data.embedding,
        ));
    }
    state
        .stage_document(
            &principal.project,
            &input.product_version,
            &input.source_id,
            &input.revision,
            &records,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishInput {
    product_version: String,
    source_id: String,
    revision: String,
    expected_active: Option<String>,
}

async fn publish(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Json(input): Json<PublishInput>,
) -> Result<StatusCode> {
    require_publisher(&principal)?;
    require_id(&input.product_version)?;
    require_id(&input.source_id)?;
    require_id(&input.revision)?;
    if let Some(expected) = &input.expected_active {
        require_id(expected)?;
    }
    state.publish_document(&principal.project, &input).await?;
    Ok(StatusCode::NO_CONTENT)
}
