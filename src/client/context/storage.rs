use super::*;
use hydradb_graph_slate::{
    commit_txn_strict, decode_vertex_property_value_record, encode_vertex_property_value_record, keys, read_txn_remote,
    remote_read_options, GraphStorageSnapshot, LocalWriteGuard, QueryFloat, SlateGraphStore, VertexPropertyList, VertexPropertyValue,
};
use slatedb::{DbTransaction, IsolationLevel};
use std::future::Future;

mod lifecycle;

pub(super) use lifecycle::ExportInput;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    readers: Option<Vec<String>>,
}

impl Record {
    pub(super) fn new(text: String, evidence: Evidence, embedding: Vec<f64>) -> Self {
        let list = VertexPropertyList::Float(embedding.into_iter().map(QueryFloat).collect());
        Self {
            text,
            evidence,
            embedding: encode_vertex_property_value_record(&VertexPropertyValue::List(list)),
            readers: None,
        }
    }

    pub(super) fn restrict(mut self, readers: Option<Vec<String>>) -> Self {
        self.readers = readers;
        self
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Active {
    revision: String,
    chunks: usize,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acl: Option<SourceAcl>,
}

impl Active {
    pub(super) fn revision(&self) -> Option<&str> {
        (!self.deleted).then_some(&self.revision)
    }

    pub(super) fn stamp(&self) -> String {
        format!(
            "{}:{}:{}",
            self.generation,
            if self.deleted { "deleted" } else { "active" },
            self.revision
        )
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SourceAcl {
    Project,
    Restricted(Vec<String>),
}

impl SourceAcl {
    pub(super) fn readers(&self) -> Option<&[String]> {
        match self {
            Self::Project => None,
            Self::Restricted(readers) => Some(readers),
        }
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Stage {
    pub(super) stamp: Option<String>,
    #[serde(default)]
    pub(super) acl: Option<SourceAcl>,
    pub(super) records: Vec<Record>,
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

#[derive(Clone, Copy)]
pub(super) enum Visibility<'a> {
    Memory(&'a str),
    Knowledge(&'a str, &'a str),
}

impl Visibility<'_> {
    fn prefix(&self, project: &Project) -> String {
        match self {
            Self::Memory(subject) => format!("{}memory/{subject}/", project.prefix),
            Self::Knowledge(version, _) => format!("{}knowledge/{version}/active/", project.prefix),
        }
    }

    fn accepts(&self, evidence: &Evidence) -> bool {
        match (self, evidence) {
            (Self::Memory(_), Evidence::Memory { .. }) => true,
            (Self::Knowledge(version, _), Evidence::Knowledge { product_version, .. }) => version == product_version,
            _ => false,
        }
    }

    fn allowed(&self, record: &Record) -> bool {
        match self {
            Self::Memory(_) => true,
            Self::Knowledge(_, subject) => record.readers.as_ref().is_none_or(|readers| readers.iter().any(|id| id == subject)),
        }
    }
}

impl Project {
    pub(super) fn binding_key(&self) -> String {
        format!("{}collection", self.prefix)
    }
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| CORRUPT)
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| CORRUPT)
}

async fn begin(store: &SlateGraphStore, project: &Project, preview: Option<&preview::Preview>) -> Result<(DbTransaction, LocalWriteGuard)> {
    store.ensure_write_authority(&project.cell, OPERATION)?;
    let guard = store.acquire_local_write_guard_no_fence(&project.cell, OPERATION).await?;
    store.validate_changing_write().await?;
    let txn = store.writer()?.begin(IsolationLevel::SerializableSnapshot)?;
    store.validate_write_fence_txn(&txn, &project.cell, OPERATION).await?;
    let key = project.binding_key();
    let binding = read_txn_remote(&txn, &key).await?;
    check_binding(project, binding.as_deref())?;
    if let Some(preview) = preview {
        preview.begin(project, &txn, binding.is_some()).await?;
    }
    if binding.is_none() {
        txn.put(key.as_bytes(), encode(&project.collection)?)?;
    }
    Ok((txn, guard))
}

pub(super) async fn count(txn: &DbTransaction, key: &str) -> Result<usize> {
    read_txn_remote(txn, key)
        .await?
        .as_deref()
        .map(decode)
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(super) async fn active(txn: &DbTransaction, base: &str, source: &str) -> Result<Option<Active>> {
    read_txn_remote(txn, &format!("{base}head/{source}"))
        .await?
        .as_deref()
        .map(decode)
        .transpose()
}

fn next_generation(head: Option<&Active>) -> Result<u64> {
    head.map_or(0, |head| head.generation).checked_add(1).ok_or(CORRUPT)
}

pub(super) async fn source_acl(txn: &DbTransaction, base: &str, source: &str, head: Option<&Active>) -> Result<Option<SourceAcl>> {
    let Some(head) = head else { return Ok(None) };
    if let Some(acl) = &head.acl {
        return Ok(Some(acl.clone()));
    }
    if head.deleted {
        return Ok((!head.revision.is_empty()).then(|| SourceAcl::Restricted(Vec::new())));
    }
    let key = format!("{base}active/{source}/0000");
    let bytes = read_txn_remote(txn, &key).await?.ok_or(CORRUPT)?;
    let record: Record = decode(&bytes)?;
    match &record.evidence {
        Evidence::Knowledge {
            source_id,
            revision,
            chunk: 0,
            ..
        } if source_id == source && revision == &head.revision => {
            Ok(Some(record.readers.map_or(SourceAcl::Project, SourceAcl::Restricted)))
        }
        _ => Err(CORRUPT),
    }
}

fn active_count_key(base: &str) -> String {
    format!("{base}active_count")
}

fn memory_count_key(principal: &Principal) -> String {
    format!("{}preview/memory_slots/{}", principal.project.prefix, principal.subject)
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
    async fn commit(&self, project: &Project, txn: DbTransaction, change: preview::Change) -> Result<()> {
        if let Some(preview) = &self.preview {
            preview.commit(project, txn, change).await
        } else {
            Ok(commit_txn_strict(txn, true).await?)
        }
    }

    pub(super) async fn write<T, F, Fut>(&self, project: &Project, change: preview::Change, operation: F) -> Result<T>
    where
        F: FnOnce(DbTransaction) -> Fut,
        Fut: Future<Output = Result<(DbTransaction, T, bool)>>,
    {
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let _permit = store.acquire_graph_write_permit(OPERATION).await?;
        let (txn, _guard) = begin(store, project, self.preview.as_ref()).await?;
        let (txn, value, changed) = operation(txn).await?;
        if changed {
            self.commit(project, txn, change).await?;
        }
        Ok(value)
    }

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
        let (txn, _guard) = begin(store, project, self.preview.as_ref()).await?;
        let prefix = Visibility::Memory(&principal.subject).prefix(project);
        let storage_key = format!("{prefix}{key}");
        let bytes = encode(&record)?;
        let prior = read_txn_remote(&txn, &storage_key).await?;
        if prior.as_deref() == Some(&bytes) {
            return Ok(());
        }
        if let Some(expiry) = record.evidence.expiry() {
            if expiry <= now_ms()? {
                return Err(Error::bad("expiry_in_past"));
            }
        }
        if self.preview.is_some() && prior.is_none() {
            let key = memory_count_key(principal);
            let mut slots = count(&txn, &key).await?;
            if slots == preview::MAX_MEMORY_SLOTS {
                let cutoff = now_ms()?;
                let mut scan = txn
                    .scan_prefix_with_options(prefix.as_bytes(), .., &hydradb_graph_slate::remote_bulk_scan_options())
                    .await?;
                let mut visited = 0;
                let mut expired = None;
                while let Some(row) = scan.next().await? {
                    visited += 1;
                    if visited > preview::MAX_MEMORY_SLOTS {
                        return Err(CORRUPT);
                    }
                    let held: Record = decode(&row.value)?;
                    if !matches!(held.evidence, Evidence::Memory { .. }) {
                        return Err(CORRUPT);
                    }
                    if held.evidence.expiry().is_some_and(|expiry| expiry <= cutoff) {
                        expired = Some(row.key);
                        break;
                    }
                }
                if let Some(expired) = expired {
                    txn.delete(expired)?;
                    slots -= 1;
                } else {
                    return Err(Error::capacity("memory_slot_limit"));
                }
            } else if slots > preview::MAX_MEMORY_SLOTS {
                return Err(CORRUPT);
            }
            txn.put(key.as_bytes(), encode(&(slots + 1))?)?;
        }
        txn.put(storage_key.as_bytes(), bytes)?;
        let change = if prior.is_some() {
            preview::Change::Memory
        } else {
            preview::Change::Metadata
        };
        self.commit(project, txn, change).await?;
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
        let (txn, _guard) = begin(store, project, self.preview.as_ref()).await?;
        let storage_key = format!("{}{key}", Visibility::Memory(&principal.subject).prefix(project));
        if read_txn_remote(&txn, &storage_key).await?.is_some() {
            if self.preview.is_some() {
                let key = memory_count_key(principal);
                let slots = count(&txn, &key).await?.checked_sub(1).ok_or(CORRUPT)?;
                txn.put(key.as_bytes(), encode(&slots)?)?;
            }
            txn.delete(storage_key.as_bytes())?;
            self.commit(project, txn, preview::Change::Memory).await?;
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
        let (txn, _guard) = begin(store, project, self.preview.as_ref()).await?;
        if let Some(existing) = read_txn_remote(&txn, &staged_key).await? {
            return if existing.as_ref() == staged {
                Ok(())
            } else {
                Err(Error::conflict("revision_payload_conflict"))
            };
        }
        txn.put(staged_key.as_bytes(), staged)?;
        self.commit(project, txn, preview::Change::Metadata).await?;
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
        let (txn, _guard) = begin(store, project, self.preview.as_ref()).await?;
        let head = active(&txn, &base, source_id).await?;
        let current = head.as_ref().and_then(Active::revision);
        if current == Some(revision.as_str()) {
            return Ok(());
        }
        if current != expected_active.as_deref() {
            return Err(Error::conflict("active_revision_mismatch"));
        }
        if read_txn_remote(&txn, &published_key).await?.is_some() {
            return Err(Error::conflict("revision_already_superseded"));
        }
        let bytes = read_txn_remote(&txn, &staged_key)
            .await?
            .ok_or(Error(StatusCode::NOT_FOUND, "revision_not_staged"))?;
        let (records, acl, generation) = if self.preview.is_some() {
            let stage: Stage = decode(&bytes)?;
            if stage.stamp != head.as_ref().map(Active::stamp) {
                return Err(Error::conflict("job_obsolete"));
            }
            let policy = stage.acl.ok_or(Error::conflict("revision_policy_required"))?;
            if stage.records.iter().any(|record| record.readers.as_deref() != policy.readers()) {
                return Err(CORRUPT);
            }
            (stage.records, Some(policy), next_generation(head.as_ref())?)
        } else {
            (decode(&bytes)?, None, 0)
        };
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
        let previous_chunks = head.as_ref().map_or(0, |head| head.chunks);
        if let Some(head) = head {
            if head.chunks > MAX_CHUNKS || head.deleted != (head.chunks == 0) {
                return Err(CORRUPT);
            }
            for ordinal in chunks..head.chunks {
                txn.delete(format!("{active_prefix}{ordinal:04}").as_bytes())?;
            }
        }
        if self.preview.is_some() {
            let key = active_count_key(&base);
            let current_count = count(&txn, &key).await?;
            let new_count = current_count.checked_sub(previous_chunks).ok_or(CORRUPT)? + chunks;
            if new_count > preview::MAX_ACTIVE_CHUNKS {
                return Err(Error::capacity("preview_active_chunk_limit"));
            }
            txn.put(key.as_bytes(), encode(&new_count)?)?;
        }
        txn.put(
            head_key.as_bytes(),
            encode(&Active {
                revision: revision.clone(),
                chunks,
                deleted: false,
                generation,
                acl,
            })?,
        )?;
        txn.put(published_key.as_bytes(), b"1")?;
        let change = if previous_chunks != 0 {
            preview::Change::Knowledge
        } else {
            preview::Change::Metadata
        };
        self.commit(project, txn, change).await?;
        Ok(())
    }

    pub(super) async fn read<T, F, Fut>(&self, project: &Project, fence: preview::Fence, operation: F) -> Result<T>
    where
        F: Fn(Arc<GraphStorageSnapshot>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let _scope = self.node.scope_capacity_release_guard();
        let cluster = self
            .node
            .cluster_for_scope_write_wait(&self.node.root_scope(), &project.cell)
            .await?;
        let store = &cluster.shard(&project.cell)?.storage;
        let unavailable = || Error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
        let epoch = store.writer_epoch().ok_or_else(unavailable)?;
        for attempt in 0..=3 {
            if attempt > 0 {
                ops::freshness(ops::Freshness::ReadRetry);
                tokio::time::sleep(Duration::from_millis(5 * attempt)).await;
            }
            let snapshot = store.snapshot().await?;
            if !matches!(snapshot.as_ref(), GraphStorageSnapshot::Writer(_)) {
                return Err(unavailable());
            }
            let proof = if let Some(preview) = &self.preview {
                if let Some(proof) = preview.prove_snapshot(project, &snapshot, fence).await? {
                    Some((preview, proof))
                } else if attempt < 3 {
                    continue;
                } else {
                    return Err(preview::GUARD_UNAVAILABLE);
                }
            } else {
                None
            };
            let value = operation(snapshot).await;
            let result = if let Some((preview, proof)) = proof {
                preview.verify_read(project, proof).and(value)
            } else {
                value
            };
            if !cluster.holds_context_writer(&project.cell, epoch) {
                return Err(unavailable());
            }
            match result {
                Err(Error(_, "visibility_changed_retry")) if self.preview.is_some() && attempt < 3 => continue,
                result => return result,
            }
        }
        Err(preview::GUARD_UNAVAILABLE)
    }

    pub(super) async fn retrieve(
        &self,
        project: &Project,
        visibility: Visibility<'_>,
        query: Vec<f64>,
        top_k: usize,
        deadline: Instant,
    ) -> Result<Response> {
        let candidate_limit = if self.preview.is_some() {
            preview::MAX_ACTIVE_CHUNKS
        } else {
            MAX_CANDIDATES
        };
        let fence = match &visibility {
            Visibility::Memory(_) => preview::Fence::Memory,
            Visibility::Knowledge(_, _) => preview::Fence::Knowledge,
        };
        self.read(project, fence, |snapshot| {
            let query = query.clone();
            async move {
                let hits = exact_search(&snapshot, project, visibility, query, top_k, deadline, candidate_limit).await?;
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
                Ok(response)
            }
        })
        .await
    }

    pub(super) async fn delete_source(&self, project: &Project, version: &str, source: &str) -> Result<()> {
        let base = format!("{}knowledge/{version}/", project.prefix);
        self.write(project, preview::Change::Knowledge, |txn| async move {
            let head = active(&txn, &base, source).await?;
            let generation = next_generation(head.as_ref())?;
            let acl = source_acl(&txn, &base, source, head.as_ref()).await?;
            if let Some(head) = head.as_ref().filter(|head| !head.deleted) {
                if !(1..=MAX_CHUNKS).contains(&head.chunks) {
                    return Err(CORRUPT);
                }
                let key = active_count_key(&base);
                let new_count = count(&txn, &key).await?.checked_sub(head.chunks).ok_or(CORRUPT)?;
                txn.put(key.as_bytes(), encode(&new_count)?)?;
                for ordinal in 0..head.chunks {
                    txn.delete(format!("{base}active/{source}/{ordinal:04}").as_bytes())?;
                }
            }
            let tombstone = Active {
                revision: head.map_or_else(String::new, |head| head.revision),
                chunks: 0,
                deleted: true,
                generation,
                acl,
            };
            txn.put(format!("{base}head/{source}").as_bytes(), encode(&tombstone)?)?;
            Ok((txn, (), true))
        })
        .await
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
    candidate_limit: usize,
) -> Result<Vec<Hit>> {
    let (scale, norm) = norm_parts(&query).ok_or(CORRUPT)?;
    for x in &mut query {
        *x = (*x / scale) / norm;
    }
    if !check_snapshot(snapshot, project).await? {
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
        if !visibility.allowed(&record) || record.evidence.expiry().is_some_and(|expiry| expiry <= cutoff) {
            continue;
        }
        candidates += 1;
        if candidates > candidate_limit {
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

pub(super) async fn check_snapshot(snapshot: &GraphStorageSnapshot, project: &Project) -> Result<bool> {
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
    Ok(binding.is_some())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ListInput {
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct ListedMemory {
    text: String,
    #[serde(flatten)]
    evidence: Evidence,
}

#[derive(Serialize)]
struct MemoryPage {
    results: Vec<ListedMemory>,
    next_after: Option<String>,
}

impl Context {
    pub(super) async fn list_memory(&self, principal: &Principal, input: ListInput, deadline: Instant) -> Result<Response> {
        let page_size = input.limit.unwrap_or(8);
        if !(1..=10).contains(&page_size) {
            return Err(Error::capacity("memory_page_limit"));
        }
        if let Some(after) = &input.after {
            require_id(after)?;
        }
        let project = &principal.project;
        let input = &input;
        self.read(project, preview::Fence::Memory, |snapshot| async move {
            let mut page = MemoryPage {
                results: Vec::new(),
                next_after: None,
            };
            if !check_snapshot(&snapshot, project).await? {
                return bounded_response(&page);
            }
            let prefix = Visibility::Memory(&principal.subject).prefix(project);
            let options = hydradb_graph_slate::remote_bulk_scan_options();
            let mut scan = snapshot.scan_prefix_with_options(prefix.as_bytes(), .., &options).await?;
            let cutoff = now_ms()?;
            let mut last = None;
            let mut visited = 0;
            while let Some(row) = scan.next().await? {
                visited += 1;
                if visited > preview::MAX_MEMORY_SLOTS {
                    return Err(Error::capacity("memory_slot_limit"));
                }
                if Instant::now() >= deadline {
                    return Err(TIMEOUT);
                }
                let record: Record = decode(&row.value)?;
                let Evidence::Memory { key, expires_at_ms, .. } = &record.evidence else {
                    return Err(CORRUPT);
                };
                if expires_at_ms.is_some_and(|expiry| expiry <= cutoff) || input.after.as_ref().is_some_and(|after| key <= after) {
                    continue;
                }
                if page.results.len() == page_size {
                    page.next_after = last;
                    break;
                }
                last = Some(key.clone());
                page.results.push(ListedMemory {
                    text: record.text,
                    evidence: record.evidence,
                });
            }
            let now = now_ms()?;
            if page.results.iter().any(|item| item.evidence.expiry().is_some_and(|at| at <= now)) {
                return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "visibility_changed_retry"));
            }
            bounded_response(&page)
        })
        .await
    }
}
