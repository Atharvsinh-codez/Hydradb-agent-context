use super::*;
use hydradb_graph_slate::{
    commit_txn_strict, decode_vertex_property_value_record, encode_vertex_property_value_record, keys, read_txn_remote,
    remote_read_options, GraphStorageSnapshot, LocalWriteGuard, QueryFloat, SlateGraphStore, VertexPropertyList, VertexPropertyValue,
};
use slatedb::{DbTransaction, IsolationLevel};

const MAX_CANDIDATES: usize = 4096;
const MAX_VISITED: usize = 8192;
const MAX_SCANNED_BYTES: usize = 128 * 1024 * 1024;
const OPERATION: &str = "agent_context";

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Evidence {
    Memory {
        key: String,
        source: String,
        expires_at_ms: Option<u64>,
    },
    Knowledge {
        source_id: String,
        source_uri: String,
        product_version: String,
        revision: String,
        chunk: usize,
    },
}

impl Evidence {
    fn expiry(&self) -> Option<u64> {
        match self {
            Self::Memory { expires_at_ms, .. } => *expires_at_ms,
            Self::Knowledge { .. } => None,
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Record {
    text: String,
    evidence: Evidence,
    embedding: String,
}

impl Record {
    pub(super) fn new(text: String, evidence: Evidence, embedding: Vec<f64>) -> Self {
        let list = VertexPropertyList::Float(embedding.into_iter().map(QueryFloat).collect());
        Self {
            text,
            evidence,
            embedding: encode_vertex_property_value_record(&VertexPropertyValue::List(list)),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Active {
    revision: String,
    chunks: usize,
}

#[derive(Serialize)]
struct Hit {
    text: String,
    #[serde(flatten)]
    evidence: Evidence,
    score: f64,
}

#[derive(Serialize)]
struct Matches {
    results: Vec<Hit>,
}

pub(super) enum Visibility<'a> {
    Memory(&'a str),
    Knowledge(&'a str),
}

impl Visibility<'_> {
    fn prefix(&self, project: &Project) -> String {
        match self {
            Self::Memory(subject) => format!("{}memory/{subject}/", project.prefix),
            Self::Knowledge(version) => format!("{}knowledge/{version}/active/", project.prefix),
        }
    }

    fn accepts(&self, evidence: &Evidence) -> bool {
        match (self, evidence) {
            (Self::Memory(_), Evidence::Memory { .. }) => true,
            (Self::Knowledge(version), Evidence::Knowledge { product_version, .. }) => version == product_version,
            _ => false,
        }
    }
}

impl Project {
    fn binding_key(&self) -> String {
        format!("{}collection", self.prefix)
    }
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| CORRUPT)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| CORRUPT)
}

async fn begin(store: &SlateGraphStore, project: &Project) -> Result<(DbTransaction, LocalWriteGuard)> {
    store.ensure_write_authority(&project.cell, OPERATION)?;
    let guard = store.acquire_local_write_guard_no_fence(&project.cell, OPERATION).await?;
    store.validate_changing_write().await?;
    let txn = store.writer()?.begin(IsolationLevel::SerializableSnapshot)?;
    store.validate_write_fence_txn(&txn, &project.cell, OPERATION).await?;
    let key = project.binding_key();
    let binding = read_txn_remote(&txn, &key).await?;
    check_binding(project, binding.as_deref())?;
    if binding.is_none() {
        txn.put(key.as_bytes(), encode(&project.collection)?)?;
    }
    Ok((txn, guard))
}

fn check_binding(project: &Project, binding: Option<&[u8]>) -> Result<()> {
    if let Some(value) = binding {
        if decode::<Collection>(value)? != project.collection {
            return Err(Error::conflict("collection_configuration_mismatch"));
        }
    }
    Ok(())
}

impl Context {
    pub(super) async fn put_memory(&self, principal: &Principal, record: Record) -> Result<()> {
        let project = &principal.project;
        let Evidence::Memory { key, .. } = &record.evidence else {
            return Err(CORRUPT);
        };
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let _permit = store.acquire_graph_write_permit(OPERATION).await?;
        let (txn, _guard) = begin(store, project).await?;
        let storage_key = format!("{}{key}", Visibility::Memory(&principal.subject).prefix(project));
        let bytes = encode(&record)?;
        if read_txn_remote(&txn, &storage_key).await?.as_deref() == Some(&bytes) {
            return Ok(());
        }
        if let Some(expiry) = record.evidence.expiry() {
            if expiry <= now_ms()? {
                return Err(Error::bad("expiry_in_past"));
            }
        }
        txn.put(storage_key.as_bytes(), bytes)?;
        commit_txn_strict(txn, true).await?;
        Ok(())
    }

    pub(super) async fn delete_memory(&self, principal: &Principal, key: &str) -> Result<()> {
        let project = &principal.project;
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let _permit = store.acquire_graph_write_permit(OPERATION).await?;
        let (txn, _guard) = begin(store, project).await?;
        let storage_key = format!("{}{key}", Visibility::Memory(&principal.subject).prefix(project));
        if read_txn_remote(&txn, &storage_key).await?.is_some() {
            txn.delete(storage_key.as_bytes())?;
            commit_txn_strict(txn, true).await?;
        }
        Ok(())
    }

    pub(super) async fn stage_document(
        &self,
        project: &Project,
        version: &str,
        source: &str,
        revision: &str,
        records: &[Record],
    ) -> Result<()> {
        let staged_key = format!("{}knowledge/{version}/staged/{source}/{revision}", project.prefix);
        let staged = encode(&records)?;
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let _permit = store.acquire_graph_write_permit(OPERATION).await?;
        let (txn, _guard) = begin(store, project).await?;
        if let Some(existing) = read_txn_remote(&txn, &staged_key).await? {
            return if existing.as_ref() == staged {
                Ok(())
            } else {
                Err(Error::conflict("revision_payload_conflict"))
            };
        }
        txn.put(staged_key.as_bytes(), staged)?;
        commit_txn_strict(txn, true).await?;
        Ok(())
    }

    pub(super) async fn publish_document(&self, project: &Project, input: &PublishInput) -> Result<()> {
        let PublishInput {
            product_version,
            source_id,
            revision,
            expected_active,
        } = input;
        let base = format!("{}knowledge/{product_version}/", project.prefix);
        let head_key = format!("{base}head/{source_id}");
        let staged_key = format!("{base}staged/{source_id}/{revision}");
        let published_key = format!("{base}published/{source_id}/{revision}");
        let active_prefix = format!("{base}active/{source_id}/");
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let _permit = store.acquire_graph_write_permit(OPERATION).await?;
        let (txn, _guard) = begin(store, project).await?;
        let head = read_txn_remote(&txn, &head_key)
            .await?
            .as_deref()
            .map(decode::<Active>)
            .transpose()?;
        let current = head.as_ref().map(|head| &head.revision);
        if current == Some(revision) {
            return Ok(());
        }
        if current != expected_active.as_ref() {
            return Err(Error::conflict("active_revision_mismatch"));
        }
        if read_txn_remote(&txn, &published_key).await?.is_some() {
            return Err(Error::conflict("revision_already_superseded"));
        }
        let bytes = read_txn_remote(&txn, &staged_key)
            .await?
            .ok_or(Error(StatusCode::NOT_FOUND, "revision_not_staged"))?;
        let records: Vec<Record> = decode(&bytes)?;
        let chunks = records.len();
        if !(1..=MAX_CHUNKS).contains(&chunks) {
            return Err(CORRUPT);
        }
        for (ordinal, record) in records.into_iter().enumerate() {
            match &record.evidence {
                Evidence::Knowledge {
                    source_id: source,
                    product_version: version,
                    revision: rev,
                    chunk,
                    ..
                } if source == source_id && version == product_version && rev == revision && *chunk == ordinal => {}
                _ => return Err(CORRUPT),
            }
            txn.put(format!("{active_prefix}{ordinal:04}").as_bytes(), encode(&record)?)?;
        }
        if let Some(head) = head {
            if !(1..=MAX_CHUNKS).contains(&head.chunks) {
                return Err(CORRUPT);
            }
            for ordinal in chunks..head.chunks {
                txn.delete(format!("{active_prefix}{ordinal:04}").as_bytes())?;
            }
        }
        txn.put(
            head_key.as_bytes(),
            encode(&Active {
                revision: revision.clone(),
                chunks,
            })?,
        )?;
        txn.put(published_key.as_bytes(), b"1")?;
        commit_txn_strict(txn, true).await?;
        Ok(())
    }

    pub(super) async fn retrieve(
        &self,
        project: &Project,
        visibility: Visibility<'_>,
        query: Vec<f64>,
        top_k: usize,
        deadline: Instant,
    ) -> Result<Response> {
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let unavailable = || Error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
        let epoch = store.writer_epoch().ok_or_else(unavailable)?;
        let snapshot = store.snapshot().await?;
        if !matches!(snapshot.as_ref(), GraphStorageSnapshot::Writer(_)) {
            return Err(unavailable());
        }
        let hits = exact_search(&snapshot, project, visibility, query, top_k, deadline).await?;
        let matches = Matches { results: hits };
        let response = bounded_response(&matches)?;
        let now = now_ms()?;
        if matches
            .results
            .iter()
            .any(|hit| hit.evidence.expiry().is_some_and(|expiry| expiry <= now))
        {
            return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "visibility_changed_retry"));
        }
        if !cluster.holds_context_writer(&project.cell, epoch) {
            return Err(unavailable());
        }
        Ok(response)
    }
}

pub(super) fn norm_parts(vector: &[f64]) -> Option<(f64, f64)> {
    let mut scale: f64 = 0.0;
    for &component in vector {
        if !component.is_finite() {
            return None;
        }
        scale = scale.max(component.abs());
    }
    if scale == 0.0 {
        return None;
    }
    let norm = vector.iter().map(|x| (x / scale).powi(2)).sum::<f64>().sqrt();
    Some((scale, norm))
}

async fn exact_search(
    snapshot: &GraphStorageSnapshot,
    project: &Project,
    visibility: Visibility<'_>,
    mut query: Vec<f64>,
    top_k: usize,
    deadline: Instant,
) -> Result<Vec<Hit>> {
    let (scale, norm) = norm_parts(&query).ok_or(CORRUPT)?;
    for x in &mut query {
        *x = (*x / scale) / norm;
    }
    let options = remote_read_options();
    let key = project.binding_key();
    let dropped_key = keys::cell_drop_marker(&project.cell);
    let pending_key = keys::cell_drop_pending_marker(&project.cell);
    let (binding, dropped, pending) = tokio::try_join!(
        snapshot.get_with_options(key.as_bytes(), &options),
        snapshot.get_with_options(dropped_key.as_bytes(), &options),
        snapshot.get_with_options(pending_key.as_bytes(), &options),
    )?;
    if dropped.is_some() || pending.is_some() {
        return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "cell_unavailable"));
    }
    check_binding(project, binding.as_deref())?;
    if binding.is_none() {
        return Ok(Vec::new());
    }
    let cutoff = now_ms()?;
    let prefix = visibility.prefix(project);
    let options = hydradb_graph_slate::remote_bulk_scan_options();
    let mut scan = snapshot.scan_prefix_with_options(prefix.as_bytes(), .., &options).await?;
    let mut best: Vec<Hit> = Vec::with_capacity(top_k);
    let (mut visited, mut candidates, mut bytes) = (0_usize, 0, 0);
    while let Some(row) = scan.next().await? {
        if Instant::now() >= deadline {
            return Err(TIMEOUT);
        }
        visited += 1;
        if visited.is_multiple_of(64) {
            tokio::task::yield_now().await;
        }
        bytes += row.key.len() + row.value.len();
        if visited > MAX_VISITED || bytes > MAX_SCANNED_BYTES {
            return Err(Error::capacity("scan_limit"));
        }
        let record: Record = decode(&row.value)?;
        if !visibility.accepts(&record.evidence) {
            return Err(CORRUPT);
        }
        if record.evidence.expiry().is_some_and(|expiry| expiry <= cutoff) {
            continue;
        }
        candidates += 1;
        if candidates > MAX_CANDIDATES {
            return Err(Error::capacity("candidate_limit"));
        }
        let VertexPropertyValue::List(VertexPropertyList::Float(vector)) =
            decode_vertex_property_value_record("context/embedding", &record.embedding).map_err(|_| CORRUPT)?
        else {
            return Err(CORRUPT);
        };
        if vector.len() != query.len() {
            return Err(CORRUPT);
        }
        let vector: Vec<_> = vector.into_iter().map(|v| v.0).collect();
        let (scale, norm) = norm_parts(&vector).ok_or(CORRUPT)?;
        let dot = vector.iter().zip(&query).map(|(x, q)| (x / scale) * q).sum::<f64>();
        let score = (dot / norm).clamp(-1.0, 1.0) + 0.0;
        let position = best.partition_point(|hit| hit.score >= score);
        if position < top_k {
            if best.len() == top_k {
                best.pop();
            }
            best.insert(
                position,
                Hit {
                    score,
                    text: record.text,
                    evidence: record.evidence,
                },
            );
        }
    }
    Ok(best)
}
