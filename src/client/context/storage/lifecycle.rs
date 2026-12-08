use super::*;
use std::fmt::Write as _;

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::client::context) enum ExportInput {
    Memory {
        after: Option<String>,
    },
    Knowledge {
        product_version: String,
        source_id: String,
        after: Option<ChunkCursor>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::client::context) struct ChunkCursor {
    revision: String,
    chunk: usize,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Cursor {
    Memory(String),
    Knowledge(ChunkCursor),
}

#[derive(Serialize)]
struct ExportRecord<'a> {
    text: String,
    #[serde(flatten)]
    evidence: Evidence,
    model: &'a str,
    embedding_encoding: &'static str,
    embedding: String,
}

#[derive(Serialize)]
struct Page<'a> {
    record: Option<ExportRecord<'a>>,
    next_after: Option<Cursor>,
}

impl Context {
    pub(in crate::client::context) async fn export_context(
        &self,
        principal: &Principal,
        input: ExportInput,
        deadline: Instant,
    ) -> Result<Response> {
        let project = &principal.project;
        let (prefix, limit) = match &input {
            ExportInput::Memory { after } => {
                if let Some(after) = after {
                    require_id(after)?;
                }
                (Visibility::Memory(&principal.subject).prefix(project), preview::MAX_MEMORY_SLOTS)
            }
            ExportInput::Knowledge {
                product_version,
                source_id,
                after,
            } => {
                require_id(product_version)?;
                require_id(source_id)?;
                if let Some(after) = after {
                    require_id(&after.revision)?;
                    if after.chunk >= MAX_CHUNKS {
                        return Err(Error::bad("invalid_export_cursor"));
                    }
                }
                (
                    format!("{}knowledge/{product_version}/active/{source_id}/", project.prefix),
                    MAX_CHUNKS,
                )
            }
        };
        let fence = match &input {
            ExportInput::Memory { .. } => preview::Fence::Memory,
            ExportInput::Knowledge { .. } => preview::Fence::Knowledge,
        };
        let input = &input;
        let prefix = prefix.as_str();
        self.read(project, fence, |snapshot| async move {
            let empty = Page {
                record: None,
                next_after: None,
            };
            if !check_snapshot(&snapshot, project).await? {
                return bounded_response(&empty);
            }
            let mut scan = snapshot
                .scan_prefix_with_options(prefix.as_bytes(), .., &hydradb_graph_slate::remote_bulk_scan_options())
                .await?;
            let mut visited = 0;
            while let Some(row) = scan.next().await? {
                visited += 1;
                if visited > limit {
                    return Err(CORRUPT);
                }
                if Instant::now() >= deadline {
                    return Err(TIMEOUT);
                }
                let record: Record = decode(&row.value)?;
                let cursor = match (input, &record.evidence) {
                    (ExportInput::Memory { after }, Evidence::Memory { key, expires_at_ms, .. }) => {
                        let now = now_ms()?;
                        if expires_at_ms.is_some_and(|expiry| expiry <= now) || after.as_ref().is_some_and(|after| key <= after) {
                            continue;
                        }
                        Cursor::Memory(key.clone())
                    }
                    (
                        ExportInput::Knowledge {
                            product_version,
                            source_id,
                            after,
                        },
                        Evidence::Knowledge {
                            product_version: version,
                            source_id: source,
                            revision,
                            chunk,
                            ..
                        },
                    ) if version == product_version && source == source_id => {
                        if !Visibility::Knowledge(product_version, &principal.subject).allowed(&record) {
                            continue;
                        }
                        if let Some(after) = after {
                            if after.revision != *revision {
                                return Err(Error::conflict("export_revision_changed"));
                            }
                            if *chunk <= after.chunk {
                                continue;
                            }
                        }
                        Cursor::Knowledge(ChunkCursor {
                            revision: revision.clone(),
                            chunk: *chunk,
                        })
                    }
                    _ => return Err(CORRUPT),
                };
                let VertexPropertyValue::List(VertexPropertyList::Float(vector)) =
                    decode_vertex_property_value_record("context/export", &record.embedding).map_err(|_| CORRUPT)?
                else {
                    return Err(CORRUPT);
                };
                if vector.len() != project.collection.dimension || vector.iter().any(|v| !v.0.is_finite()) {
                    return Err(CORRUPT);
                }
                let mut embedding = String::with_capacity(vector.len() * 16);
                for component in vector {
                    write!(embedding, "{:016x}", component.0.to_bits()).map_err(|_| CORRUPT)?;
                }
                let expiry = record.evidence.expiry();
                let response = bounded_response(&Page {
                    record: Some(ExportRecord {
                        text: record.text,
                        evidence: record.evidence,
                        model: &project.collection.model,
                        embedding_encoding: "f64be_hex",
                        embedding,
                    }),
                    next_after: Some(cursor),
                })?;
                let now = now_ms()?;
                if expiry.is_some_and(|expiry| expiry <= now) {
                    return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "visibility_changed_retry"));
                }
                return Ok(response);
            }
            bounded_response(&empty)
        })
        .await
    }

    pub(in crate::client::context) async fn delete_memories(&self, principal: &Principal) -> Result<usize> {
        let project = &principal.project;
        let prefix = Visibility::Memory(&principal.subject).prefix(project);
        self.write(project, preview::Change::Memory, |txn| async move {
            let count_key = memory_count_key(principal);
            let expected = count(&txn, &count_key).await?;
            let keys = {
                let options = hydradb_graph_slate::remote_bulk_scan_options();
                let mut scan = txn.scan_prefix_with_options(prefix.as_bytes(), .., &options).await?;
                let mut keys = Vec::with_capacity(expected.min(preview::MAX_MEMORY_SLOTS));
                while let Some(row) = scan.next().await? {
                    if keys.len() >= preview::MAX_MEMORY_SLOTS {
                        return Err(CORRUPT);
                    }
                    keys.push(row.key);
                }
                keys
            };
            let deleted = keys.len();
            if deleted != expected {
                return Err(CORRUPT);
            }
            if deleted != 0 {
                for key in keys {
                    txn.delete(key)?;
                }
                txn.delete(count_key.as_bytes())?;
            }
            Ok((txn, deleted, deleted != 0))
        })
        .await
    }
}
