use super::*;
use crate::scheduler::{self, Delta};

const PUT: i8 = 0;
const DELETE: i8 = 1;
const DELETE_RANGE: i8 = 2;

pub(super) fn append_requests(tx: &Transaction<'_>, admissions: &[Admission<'_>]) -> Result<()> {
    let mut requests = tx.appender("request_log")?;
    let mut mutations = tx.appender("request_mutations")?;
    for admission in admissions {
        let (commands, activation, refresh) = match admission.request {
            Request::Mutations { mutations } => (&mutations[..], None, None),
            Request::Activate { .. } => (&[][..], Some(admission.payload), None),
            Request::ApplyRefresh { id } => (&[][..], None, Some(id.as_str())),
        };
        requests.append_row(params![
            admission.sequence,
            admission.source,
            admission.request_id,
            commands.len() as u64,
            activation,
            refresh,
            (admission.payload.len() + admission.source.len() + admission.request_id.len()) as u64,
        ])?;
        for (ordinal, command) in commands.iter().enumerate() {
            let (op, stream, time, sample, end, data) = match command {
                Mutation::Put { key, data } => (
                    PUT,
                    key.stream.as_str(),
                    Some(key.time),
                    Some(key.sample),
                    None,
                    Some(data),
                ),
                Mutation::Delete { key } => (
                    DELETE,
                    key.stream.as_str(),
                    Some(key.time),
                    Some(key.sample),
                    None,
                    None,
                ),
                Mutation::DeleteRange { stream, start, end } => {
                    (DELETE_RANGE, stream.as_str(), *start, None, *end, None)
                }
            };
            mutations.append_row(params![
                admission.sequence,
                ordinal as u64,
                op,
                stream,
                time,
                sample,
                end,
                data.and_then(|data| data.value.number()),
                data.and_then(|data| data.value.text()),
                data.map(|data| data.quality),
            ])?;
        }
    }
    mutations.flush()?;
    requests.flush()?;
    Ok(())
}

pub(super) fn trim_requests(tx: &Transaction<'_>, applied: u64) -> Result<()> {
    tx.execute("DELETE FROM request_mutations WHERE seq<=?", [applied])?;
    tx.execute("DELETE FROM request_log WHERE seq<=?", [applied])?;
    Ok(())
}

fn read_mutation(row: &::duckdb::Row<'_>) -> Result<Mutation> {
    let key = || -> Result<Key> {
        Ok(Key {
            stream: row.get(3)?,
            time: row.get(4)?,
            sample: row.get(5)?,
        })
    };
    Ok(match row.get::<_, i8>(2)? {
        PUT => Mutation::Put {
            key: key()?,
            data: Value {
                value: scalar(row.get(7)?, row.get(8)?)?,
                quality: row.get(9)?,
            },
        },
        DELETE => Mutation::Delete { key: key()? },
        DELETE_RANGE => Mutation::DeleteRange {
            stream: row.get(3)?,
            start: row.get(4)?,
            end: row.get(6)?,
        },
        _ => return Err(invalid("invalid logged mutation kind")),
    })
}

impl DuckDb {
    /// Load the request headers and commands for a contiguous sequence range.
    /// Headers also represent empty requests, which still advance the frontier.
    pub(super) fn read_requests(&self, after: u64, through: u64) -> Result<Vec<LoggedRequest>> {
        if after >= through {
            return Ok(Vec::new());
        }
        let mut statement = self.db.prepare_cached(
            "SELECT seq, mutation_count, activation, refresh, payload_bytes FROM request_log
             WHERE seq>? AND seq<=? ORDER BY seq",
        )?;
        let rows = statement.query_map(params![after, through], |row| {
            Ok((
                row.get::<_, u64>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, usize>(4)?,
            ))
        })?;
        let headers = rows.collect::<::duckdb::Result<Vec<_>>>()?;
        if headers.len() as u64 != through - after {
            return Err(invalid("gap in request log"));
        }
        let mut statement = self.db.prepare_cached(
            "SELECT seq, ordinal, op, stream, event_time, sample, end_time, value, text, quality
             FROM request_mutations WHERE seq>? AND seq<=? ORDER BY seq, ordinal",
        )?;
        let mut rows = statement.query(params![after, through])?;
        let mut result = Vec::with_capacity(headers.len());
        for (sequence, count, activation, refresh, bytes) in headers {
            if sequence != after + result.len() as u64 + 1 {
                return Err(invalid("gap in request log"));
            }
            let request = if let Some(id) = refresh {
                if count != 0 || activation.is_some() || !cached::managed_run(&id) {
                    return Err(invalid("invalid logged cached refresh"));
                }
                Request::ApplyRefresh { id }
            } else if let Some(activation) = activation {
                match serde_json::from_str(&activation)? {
                    request @ Request::Activate { .. } if count == 0 => request,
                    _ => return Err(invalid("invalid logged activation")),
                }
            } else {
                let mut mutations = Vec::new();
                for ordinal in 0..count {
                    let row = rows
                        .next()?
                        .ok_or_else(|| invalid("missing logged mutation"))?;
                    if row.get::<_, u64>(0)? != sequence || row.get::<_, u64>(1)? != ordinal {
                        return Err(invalid("invalid logged mutation position"));
                    }
                    mutations.push(read_mutation(row)?);
                }
                Request::Mutations { mutations }
            };
            result.push(LoggedRequest {
                sequence,
                request,
                bytes,
            });
        }
        if rows.next()?.is_some() {
            return Err(invalid("mutation outside its logged request"));
        }
        Ok(result)
    }

    /// Derived versions have already been loaded. Replay only source commands,
    /// at the exact request cuts recorded by each published epoch.
    pub(super) fn replay_sources(
        &self,
        mut replayed: Replayed,
        published: u64,
        applied: u64,
    ) -> Result<Replayed> {
        let sealed = replayed.archive.sealed;
        let sealed_applied: u64 = if sealed == 0 {
            0
        } else {
            self.db.query_row(
                "SELECT applied FROM epochs WHERE epoch=?",
                [sealed],
                |row| row.get(0),
            )?
        };
        let mut snapshot = Snapshot {
            epoch: sealed,
            applied: sealed_applied,
            sealed_through: sealed,
            streams: std::mem::take(&mut replayed.streams),
            ..Snapshot::default()
        };
        let mut requests = VecDeque::new();
        while snapshot.epoch < published {
            let epochs = self.epochs(snapshot.epoch, 1024)?;
            if epochs.is_empty() {
                return Err(invalid("missing published epoch records"));
            }
            for (epoch, through) in epochs {
                if epoch != snapshot.epoch + 1
                    || epoch > published
                    || through < snapshot.applied
                    || through > applied
                {
                    return Err(invalid("invalid epoch log frontier"));
                }
                let mut candidate = snapshot.clone();
                candidate.epoch = epoch;
                candidate.applied = through;
                let mut delta = Delta::new();
                let mut bytes = 0usize;
                for sequence in snapshot.applied + 1..=through {
                    if requests.is_empty() {
                        requests = self
                            .read_requests(
                                sequence - 1,
                                (sequence - 1).saturating_add(256).min(applied),
                            )?
                            .into();
                    }
                    let request = requests
                        .pop_front()
                        .ok_or_else(|| invalid("missing applied request"))?;
                    if request.sequence != sequence {
                        return Err(invalid("invalid applied request sequence"));
                    }
                    bytes = bytes.saturating_add(request.bytes);
                    if let Request::Mutations { mutations } = request.request {
                        scheduler::apply_source(
                            &snapshot,
                            &mut candidate,
                            &mut delta,
                            sequence,
                            mutations,
                        )?;
                    }
                }
                if !delta.is_empty() {
                    let changes = scheduler::changes(&snapshot, &candidate, &delta)?;
                    candidate.publish_versions(&snapshot, &changes)?;
                    if !changes.is_empty() {
                        bytes = bytes.saturating_add(index_changes(
                            replayed.keys.entry(epoch).or_default(),
                            &changes,
                        ));
                    }
                }
                if bytes != 0 {
                    let total = replayed.bytes.entry(epoch).or_default();
                    *total = total.saturating_add(bytes);
                }
                snapshot = candidate;
            }
        }
        if snapshot.applied != applied {
            return Err(invalid("applied frontier does not match the epoch log"));
        }
        replayed.streams = snapshot.streams;
        Ok(replayed)
    }
}
