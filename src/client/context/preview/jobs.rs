use super::*;
use crate::client::context::storage::{
    active, check_snapshot, count, decode, encode, source_acl, Active, Evidence, Record, SourceAcl, Stage,
};

const JOB_LIMIT: usize = 128;
const PROVIDER_CHUNK_BUDGET: usize = 512;
const MAX_ATTEMPTS: usize = 3;
const CLAIM_MS: u64 = 15_000;
const NOT_FOUND: Error = Error(StatusCode::NOT_FOUND, "job_not_found");
const OBSOLETE: Error = Error(StatusCode::CONFLICT, "job_obsolete");

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    product_version: String,
    source_id: String,
    revision: String,
    expected_active: Option<String>,
    source_uri: String,
    model: String,
    readers: Option<Vec<String>>,
    sharing: Option<Sharing>,
    chunks: Vec<Chunk>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Sharing {
    Project,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Chunk {
    excerpt: String,
    embedding: Option<Vec<f64>>,
}

impl Input {
    fn validate(&mut self, project: &Project) -> Result<()> {
        require_id(&self.product_version)?;
        require_id(&self.source_id)?;
        require_id(&self.revision)?;
        if let Some(expected) = &self.expected_active {
            require_id(expected)?;
        }
        if self.model != project.collection.model {
            return Err(Error::bad("embedding_model_mismatch"));
        }
        validate_text(&self.source_uri, MAX_SOURCE)?;
        if !(1..=MAX_CHUNKS).contains(&self.chunks.len()) {
            return Err(Error::capacity("chunk_count_limit"));
        }
        if self.sharing.is_some() && self.readers.is_some() {
            return Err(Error::bad("ambiguous_source_policy"));
        }
        if let Some(readers) = &mut self.readers {
            if readers.len() > 32 {
                return Err(Error::capacity("source_reader_limit"));
            }
            for reader in readers.iter() {
                require_id(reader)?;
                if !project.subject_ids.contains(reader) {
                    return Err(Error::bad("unknown_source_reader"));
                }
            }
            readers.sort_unstable();
            readers.dedup();
        }
        let byo = self.chunks[0].embedding.is_some();
        for chunk in &self.chunks {
            validate_text(&chunk.excerpt, MAX_TEXT)?;
            match &chunk.embedding {
                Some(embedding) if byo => validate_embedding(project, &self.model, embedding)?,
                None if !byo => (),
                _ => return Err(Error::bad("mixed_embedding_modes")),
            }
        }
        Ok(())
    }

    fn base(&self, project: &Project) -> String {
        format!("{}knowledge/{}/", project.prefix, self.product_version)
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Pending,
    Running,
    Retryable,
    Staged,
}

#[derive(Deserialize, Serialize)]
struct Job {
    owner: String,
    input: Input,
    input_hash: [u8; 32],
    byo_bits: Option<Vec<Vec<u64>>>,
    stamp: Option<String>,
    #[serde(default)]
    acl: Option<SourceAcl>,
    phase: Phase,
    attempts: usize,
    claim_until_ms: u64,
}

impl Job {
    fn if_owned(self, owner: &str) -> Result<Self> {
        if self.owner == owner {
            Ok(self)
        } else {
            Err(NOT_FOUND)
        }
    }

    fn view(&self, id: String) -> JobView {
        JobView {
            id,
            product_version: self.input.product_version.clone(),
            source_id: self.input.source_id.clone(),
            revision: self.input.revision.clone(),
            phase: self.phase,
            attempts: self.attempts,
        }
    }

    async fn ensure_current(&self, project: &Project, txn: &DbTransaction) -> Result<()> {
        if active(txn, &self.input.base(project), &self.input.source_id)
            .await?
            .as_ref()
            .map(Active::stamp)
            != self.stamp
        {
            return Err(OBSOLETE);
        }
        if self.acl.is_none() {
            return Err(Error::conflict("revision_policy_required"));
        }
        Ok(())
    }
}

#[derive(Serialize)]
pub(super) struct JobView {
    id: String,
    product_version: String,
    source_id: String,
    revision: String,
    phase: Phase,
    attempts: usize,
}

fn job_key(project: &Project, id: &str) -> String {
    format!("{}preview/jobs/{id}", project.prefix)
}

async fn find_job(txn: &DbTransaction, key: &str) -> Result<Option<Job>> {
    read_txn_remote(txn, key).await?.as_deref().map(decode).transpose()
}

pub(super) async fn submit(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path(id): Path<String>,
    Json(mut input): Json<Input>,
) -> Result<Json<JobView>> {
    require_publisher(&principal)?;
    require_id(&id)?;
    let project = &principal.project;
    let owner = principal.subject.as_str();
    input.validate(project)?;
    let input_hash: [u8; 32] = Sha256::digest(encode(&input)?).into();
    let byo_bits = if input.chunks[0].embedding.is_some() {
        Some(
            input
                .chunks
                .iter_mut()
                .map(|chunk| {
                    let embedding = chunk.embedding.take().ok_or(CORRUPT)?;
                    Ok(embedding.into_iter().map(f64::to_bits).collect())
                })
                .collect::<Result<Vec<_>>>()?,
        )
    } else {
        None
    };
    let key = job_key(project, &id);
    let view = state
        .write(project, Change::Metadata, |txn| async move {
            if let Some(existing) = find_job(&txn, &key).await? {
                let existing = existing.if_owned(owner)?;
                return if existing.input_hash == input_hash {
                    Ok((txn, existing.view(id), false))
                } else {
                    Err(Error::conflict("job_payload_conflict"))
                };
            }
            let base = input.base(project);
            let head = active(&txn, &base, &input.source_id).await?;
            if head.as_ref().and_then(Active::revision) != input.expected_active.as_deref() {
                return Err(Error::conflict("active_revision_mismatch"));
            }
            let acl = match (&input.readers, &input.sharing) {
                (Some(readers), None) => SourceAcl::Restricted(readers.clone()),
                (None, Some(Sharing::Project)) => SourceAcl::Project,
                (None, None) => source_acl(&txn, &base, &input.source_id, head.as_ref())
                    .await?
                    .unwrap_or_else(|| SourceAcl::Restricted(vec![owner.to_owned()])),
                _ => return Err(CORRUPT),
            };
            let count_key = format!("{}preview/job_count", project.prefix);
            let jobs = count(&txn, &count_key).await?;
            if jobs >= JOB_LIMIT {
                return Err(Error::capacity("preview_job_limit"));
            }
            let job = Job {
                owner: owner.to_owned(),
                input,
                input_hash,
                byo_bits,
                stamp: head.as_ref().map(Active::stamp),
                acl: Some(acl),
                phase: Phase::Pending,
                attempts: 0,
                claim_until_ms: 0,
            };
            txn.put(key.as_bytes(), encode(&job)?)?;
            txn.put(count_key.as_bytes(), encode(&(jobs + 1))?)?;
            Ok((txn, job.view(id), true))
        })
        .await?;
    Ok(Json(view))
}

pub(super) async fn status(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<JobView>> {
    require_id(&id)?;
    let project = &principal.project;
    let owner = principal.subject.as_str();
    let key = job_key(project, &id);
    let key = key.as_str();
    let id = id.as_str();
    let view = state
        .read(project, Fence::Receipt, |snapshot| async move {
            if !check_snapshot(&snapshot, project).await? {
                return Err(NOT_FOUND);
            }
            let bytes = snapshot
                .get_with_options(key.as_bytes(), &remote_read_options())
                .await?
                .ok_or(NOT_FOUND)?;
            Ok(decode::<Job>(&bytes)?.if_owned(owner)?.view(id.to_owned()))
        })
        .await?;
    Ok(Json(view))
}

pub(super) async fn run(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<JobView>> {
    require_publisher(&principal)?;
    require_id(&id)?;
    let project = &principal.project;
    let owner = principal.subject.as_str();
    let key = job_key(project, &id);
    let adapter = state.preview.as_ref().and_then(|preview| preview.adapter.as_ref());
    let job = state
        .write(project, Change::Metadata, |txn| async {
            let txn: DbTransaction = txn;
            let mut job = find_job(&txn, &key).await?.ok_or(NOT_FOUND)?.if_owned(owner)?;
            if job.phase == Phase::Staged {
                return Ok((txn, job, false));
            }
            job.ensure_current(project, &txn).await?;
            let now = now_ms()?;
            if job.phase == Phase::Running && now < job.claim_until_ms {
                return Err(Error::conflict("job_running"));
            }
            if job.attempts >= MAX_ATTEMPTS {
                return Err(Error::capacity("job_attempt_limit"));
            }
            if job.byo_bits.is_none() {
                if adapter.is_none() {
                    return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "embedding_adapter_disabled"));
                }
                let budget = format!("{}preview/provider_chunks_reserved", project.prefix);
                let used = count(&txn, &budget).await?;
                let reserved = used.checked_add(job.input.chunks.len()).ok_or(CORRUPT)?;
                if reserved > PROVIDER_CHUNK_BUDGET {
                    return Err(Error::capacity("embedding_project_budget"));
                }
                txn.put(budget.as_bytes(), encode(&reserved)?)?;
            }
            job.attempts += 1;
            job.phase = Phase::Running;
            job.claim_until_ms = now.saturating_add(CLAIM_MS);
            txn.put(key.as_bytes(), encode(&job)?)?;
            Ok((txn, job, true))
        })
        .await?;
    if job.phase == Phase::Staged {
        return Ok(Json(job.view(id)));
    }
    let result = if let Some(bits) = &job.byo_bits {
        Ok(bits
            .iter()
            .map(|vector| vector.iter().copied().map(f64::from_bits).collect())
            .collect())
    } else {
        let texts: Vec<_> = job.input.chunks.iter().map(|chunk| chunk.excerpt.as_str()).collect();
        adapter.ok_or(CORRUPT)?.embed(project, &texts).await
    };
    let attempt = job.attempts;
    let view = state
        .write(project, Change::Metadata, |txn| async move {
            let mut job = find_job(&txn, &key).await?.ok_or(NOT_FOUND)?.if_owned(owner)?;
            if job.phase != Phase::Running || job.attempts != attempt {
                return Err(OBSOLETE);
            }
            let outcome = match result {
                Err(error) => {
                    job.phase = Phase::Retryable;
                    Err(error)
                }
                Ok(vectors) => match stage(project, &job, &txn, vectors).await {
                    Ok(()) => {
                        job.phase = Phase::Staged;
                        Ok(job.view(id))
                    }
                    Err(error) if error.0 == StatusCode::CONFLICT => {
                        job.phase = Phase::Retryable;
                        Err(error)
                    }
                    Err(error) => return Err(error),
                },
            };
            txn.put(key.as_bytes(), encode(&job)?)?;
            Ok((txn, outcome, true))
        })
        .await??;
    Ok(Json(view))
}

async fn stage(project: &Project, job: &Job, txn: &DbTransaction, vectors: Vec<Vec<f64>>) -> Result<()> {
    job.ensure_current(project, txn).await?;
    let input = &job.input;
    let base = input.base(project);
    let key = format!("{base}staged/{}/{}", input.source_id, input.revision);
    if vectors.len() != input.chunks.len() {
        return Err(CORRUPT);
    }
    let acl = job.acl.clone().ok_or(CORRUPT)?;
    let records = input
        .chunks
        .iter()
        .zip(vectors)
        .enumerate()
        .map(|(chunk, (data, vector))| {
            Record::new(
                data.excerpt.clone(),
                Evidence::Knowledge {
                    source_id: input.source_id.clone(),
                    source_uri: input.source_uri.clone(),
                    product_version: input.product_version.clone(),
                    revision: input.revision.clone(),
                    chunk,
                },
                vector,
            )
            .restrict(acl.readers().map(<[String]>::to_vec))
        })
        .collect();
    let bytes = encode(&Stage {
        stamp: job.stamp.clone(),
        acl: Some(acl),
        records,
    })?;
    if let Some(previous) = read_txn_remote(txn, &key).await? {
        if previous.as_ref() != bytes {
            return Err(Error::conflict("revision_payload_conflict"));
        }
    } else {
        txn.put(key.as_bytes(), bytes)?;
    }
    Ok(())
}

pub(super) async fn delete(
    State(state): State<Arc<Context>>,
    Extension(principal): Extension<Arc<Principal>>,
    Path((version, source)): Path<(String, String)>,
) -> Result<StatusCode> {
    require_publisher(&principal)?;
    require_id(&version)?;
    require_id(&source)?;
    state.delete_source(&principal.project, &version, &source).await?;
    Ok(StatusCode::NO_CONTENT)
}
