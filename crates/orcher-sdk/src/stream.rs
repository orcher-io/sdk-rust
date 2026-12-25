//! Streams: what a running task or actor operation writes as it goes, such
//! as a model's tokens or progress, for clients to read live.
//!
//! A task writes to its workflow run's streams with
//! [`TaskContext::stream`](crate::task::TaskContext::stream), an exclusive
//! actor operation to its actor instance's with
//! [`ActorContext::stream`](crate::actor::ActorContext::stream). A client
//! reads either with `stream(name)` on a
//! [`WorkflowHandle`](crate::client::WorkflowHandle) or an
//! [`ActorInvocationClient`](crate::actor::ActorInvocationClient), from any
//! offset, and can resume after a disconnect from the last offset it saw. A
//! stream is created by its first chunk.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use orcher_proto::host::v1::{stream_append, ActorOperationRef, StreamAppend, StreamAppended};
use orcher_proto::kernel::v1::Payload;
use orcher_proto::prost::Message;
use serde::{de::DeserializeOwned, Serialize};

use crate::error::{Error, Result};

/// The stream a `stream()` call without a name writes or reads.
pub const DEFAULT_STREAM: &str = "default";

/// Who writes: a task attempt, or an actor operation.
#[derive(Clone)]
pub(crate) enum Writer {
    Task(Vec<u8>),
    Actor {
        operation_id: String,
        execution_id: String,
    },
}

/// Writes to one stream. Get one from `ctx.stream(name)`.
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// async fn answer(ctx: TaskContext, prompt: String) -> Result<String> {
///     let mut answer = String::new();
///     for token in ["Good", " day"] {
///         ctx.stream("tokens").write(&token).await?;
///         answer.push_str(token);
///     }
///     Ok(answer)
/// }
/// ```
pub struct StreamWriter {
    name: String,
    host: Option<(orcher_sdk_core::EncodedHost, Writer)>,
    on_cancel: Option<Arc<tokio_util::sync::CancellationToken>>,
}

impl StreamWriter {
    pub(crate) fn new(
        name: String,
        host: Option<(orcher_sdk_core::EncodedHost, Writer)>,
        on_cancel: Option<Arc<tokio_util::sync::CancellationToken>>,
    ) -> Self {
        Self {
            name,
            host,
            on_cancel,
        }
    }

    /// The stream's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Appends `value`, JSON-encoded, and returns its offset in the stream.
    ///
    /// Each call is stored once: the worker resends a write that did not get
    /// through, and a retried attempt's chunks are kept apart by attempt.
    ///
    /// # Errors
    ///
    /// A value that does not serialize, a context no worker runs, a shared
    /// actor operation, or the engine's error once resending gives up.
    pub async fn write(&self, value: &impl Serialize) -> Result<u64> {
        if self.name.trim().is_empty() {
            return Err(Error::Configuration("a stream needs a name".into()));
        }
        let Some((host, writer)) = &self.host else {
            return Err(Error::Configuration(
                "this context is not run by a worker, so it has no streams".into(),
            ));
        };
        let append = self.append(writer, value)?;
        let answer = host.append_stream(&append.encode_to_vec()).await?;
        self.offset_of(&answer)
    }

    /// The host message that writes `value`.
    fn append(&self, writer: &Writer, value: &impl Serialize) -> Result<StreamAppend> {
        let data = serde_json::to_vec(value)
            .map_err(|e| Error::Serialization(format!("a stream chunk is not JSON: {e}")))?;
        Ok(StreamAppend {
            writer: Some(match writer {
                Writer::Task(token) => stream_append::Writer::TaskToken(token.clone()),
                Writer::Actor {
                    operation_id,
                    execution_id,
                } => stream_append::Writer::ActorOperation(ActorOperationRef {
                    operation_id: operation_id.clone(),
                    execution_id: execution_id.clone(),
                    ..Default::default()
                }),
            }),
            chunks: vec![orcher_proto::host::v1::StreamChunk {
                stream: self.name.clone(),
                data: Some(Payload {
                    data,
                    metadata: [("encoding".to_string(), b"json".to_vec())].into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    /// The chunk's offset, from the host's answer; a cancel the engine asked
    /// for reaches the task.
    fn offset_of(&self, answer: &[u8]) -> Result<u64> {
        let appended = StreamAppended::decode(answer).map_err(|e| {
            Error::Other(format!(
                "the worker host answered a stream write with bytes that are not a StreamAppended: {e}"
            ))
        })?;
        if appended.cancel_requested {
            if let Some(token) = &self.on_cancel {
                token.cancel();
            }
        }
        appended
            .offsets
            .first()
            .copied()
            .ok_or_else(|| Error::Other("the worker host gave the stream write no offset".into()))
    }
}

impl std::fmt::Debug for StreamWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("StreamWriter").field(&self.name).finish()
    }
}

/// One chunk a client read from a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamChunk {
    /// Where the chunk is in its stream, from 0.
    pub offset: u64,
    /// The chunk as written: the JSON encoding of what was written.
    pub data: Vec<u8>,
    /// The attempt of the task or operation that wrote it.
    pub attempt: u32,
    /// The task that wrote it; empty for an actor operation.
    pub task_id: String,
    /// The actor operation that wrote it; empty for a task.
    pub operation_id: String,
    /// When the engine stored it.
    pub written_at: Option<SystemTime>,
    /// The workflow run whose stream it is; empty for an actor's.
    pub run_id: String,
}

impl StreamChunk {
    /// The value written, decoded from its JSON.
    ///
    /// # Errors
    ///
    /// When the chunk does not decode as `T`.
    pub fn value<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.data)
            .map_err(|e| Error::Serialization(crate::payload::read_failure::<T>(&e).to_string()))
    }
}

/// What a reader reads.
#[derive(Clone)]
pub(crate) enum Source {
    Run {
        client: Box<orcher_sdk_core::client::WorkflowClient>,
        workflow_id: String,
        run_id: Option<String>,
        follow_runs: bool,
    },
    Actor {
        client: Arc<orcher_sdk_core::client::ActorClient>,
        actor_name: String,
        key: String,
        operation_id: Option<String>,
    },
}

/// Reads one stream, chunk by chunk.
///
/// Get one from [`WorkflowHandle::stream`](crate::client::WorkflowHandle::stream)
/// or [`ActorInvocationClient::stream`](crate::actor::ActorInvocationClient::stream).
/// [`next`](Self::next) waits for each chunk as it is written and gives
/// `None` once the stream is closed: a run's stream when its run has ended
/// (going on into the run that continues it), an actor operation's when that
/// operation has finished. A whole actor instance's stream never closes.
///
/// [`next_offset`](Self::next_offset) is where it reads next: keep it to
/// resume later.
///
/// ```rust,no_run
/// # use orcher_sdk::prelude::*;
/// # async fn show(handle: WorkflowHandle) -> Result<()> {
/// let mut tokens = handle.stream("tokens");
/// while let Some(chunk) = tokens.next().await? {
///     print!("{}", chunk.value::<String>()?);
/// }
/// # Ok(())
/// # }
/// ```
pub struct StreamReader {
    source: Source,
    name: String,
    next_offset: u64,
    wait: Duration,
    first_available_offset: u64,
    closed: bool,
    buffered: VecDeque<StreamChunk>,
}

impl StreamReader {
    pub(crate) fn new(source: Source, name: impl Into<String>) -> Self {
        Self {
            source,
            name: name.into(),
            next_offset: 0,
            wait: Duration::from_secs(60),
            first_available_offset: 0,
            closed: false,
            buffered: VecDeque::new(),
        }
    }

    /// Starts reading at `offset` instead of 0, for example where an earlier
    /// reader stopped.
    pub fn from_offset(mut self, offset: u64) -> Self {
        self.next_offset = offset;
        self
    }

    /// How long one read waits for a new chunk before asking again; 60
    /// seconds unless set, at most 5 minutes.
    pub fn wait(mut self, wait: Duration) -> Self {
        self.wait = wait.min(orcher_sdk_core::client::stream::MAX_STREAM_WAIT);
        self
    }

    /// Stays on the run read first instead of going on into the run that
    /// continues it. Does nothing for an actor's stream.
    pub fn this_run_only(mut self) -> Self {
        if let Source::Run { follow_runs, .. } = &mut self.source {
            *follow_runs = false;
        }
        self
    }

    /// Where the reader reads next: the offset after the last chunk it gave.
    pub fn next_offset(&self) -> u64 {
        self.next_offset - self.buffered.len() as u64
    }

    /// The first offset the engine still holds, as of the last read; chunks
    /// before it were trimmed.
    pub fn first_available_offset(&self) -> u64 {
        self.first_available_offset
    }

    /// The next chunk, waiting for it to be written; `None` once the stream
    /// is closed and every chunk was read.
    ///
    /// # Errors
    ///
    /// The engine's error, such as an unknown workflow.
    pub async fn next(&mut self) -> Result<Option<StreamChunk>> {
        while self.buffered.is_empty() && !self.closed {
            self.fill().await?;
        }
        Ok(self.buffered.pop_front())
    }

    async fn fill(&mut self) -> Result<()> {
        let opts =
            orcher_sdk_core::client::StreamReadOpts::new(self.name.clone(), self.next_offset)
                .with_wait(self.wait);
        let read = match &self.source {
            Source::Run {
                client,
                workflow_id,
                run_id,
                ..
            } => {
                client
                    .read_run_stream(workflow_id.clone(), run_id.clone(), opts)
                    .await?
            }
            Source::Actor {
                client,
                actor_name,
                key,
                operation_id,
            } => {
                client
                    .read_actor_stream(actor_name.clone(), key.clone(), operation_id.clone(), opts)
                    .await?
            }
        };
        self.take(read);
        Ok(())
    }

    /// Takes in what one read got.
    fn take(&mut self, read: orcher_sdk_core::client::StreamRead) {
        self.first_available_offset = read.first_available_offset;
        self.next_offset = read.next_offset;
        let empty = read.chunks.is_empty();
        self.buffered
            .extend(read.chunks.into_iter().map(|c| StreamChunk {
                offset: c.offset,
                data: c.data,
                attempt: c.attempt,
                task_id: c.task_id,
                operation_id: c.operation_id,
                written_at: c.written_at,
                run_id: read.run_id.clone(),
            }));
        if !empty || !read.closed {
            return;
        }
        // Ended with every chunk read: go on with the run that continues
        // this one, if any.
        match &mut self.source {
            Source::Run {
                run_id,
                follow_runs: true,
                ..
            } if !read.successor_run_id.is_empty() => {
                *run_id = Some(read.successor_run_id);
                self.next_offset = 0;
            }
            _ => self.closed = true,
        }
    }
}

impl std::fmt::Debug for StreamReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamReader")
            .field("name", &self.name)
            .field("next_offset", &self.next_offset())
            .field("closed", &self.closed)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer(token: Option<Arc<tokio_util::sync::CancellationToken>>) -> StreamWriter {
        StreamWriter::new("tokens".into(), None, token)
    }

    #[test]
    fn a_write_is_one_json_chunk_from_its_writer() {
        let task = writer(None)
            .append(&Writer::Task(b"tok".to_vec()), &"Good")
            .unwrap();
        assert_eq!(
            task.writer,
            Some(stream_append::Writer::TaskToken(b"tok".to_vec()))
        );
        let chunk = &task.chunks[0];
        assert_eq!(chunk.stream, "tokens");
        let data = chunk.data.as_ref().unwrap();
        assert_eq!(data.data, br#""Good""#);
        assert_eq!(data.metadata["encoding"], b"json");

        let actor = writer(None)
            .append(
                &Writer::Actor {
                    operation_id: "op-1".into(),
                    execution_id: "exec-1".into(),
                },
                &serde_json::json!({"done": true}),
            )
            .unwrap();
        match actor.writer {
            Some(stream_append::Writer::ActorOperation(op)) => {
                assert_eq!(
                    (op.operation_id.as_str(), op.execution_id.as_str()),
                    ("op-1", "exec-1")
                )
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_hosts_answer_gives_the_offset_and_a_cancel_reaches_the_task() {
        let token = Arc::new(tokio_util::sync::CancellationToken::new());
        let stream = writer(Some(Arc::clone(&token)));
        let answer = |cancel| {
            StreamAppended {
                offsets: vec![4],
                cancel_requested: cancel,
                ..Default::default()
            }
            .encode_to_vec()
        };
        assert_eq!(stream.offset_of(&answer(false)).unwrap(), 4);
        assert!(!token.is_cancelled());
        assert_eq!(stream.offset_of(&answer(true)).unwrap(), 4);
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn a_context_no_worker_runs_cannot_write() {
        assert!(matches!(
            writer(None).write(&1).await,
            Err(Error::Configuration(_))
        ));
    }

    fn read(
        first: u64,
        values: &[&str],
        closed: bool,
        run_id: &str,
        successor: &str,
    ) -> orcher_sdk_core::client::StreamRead {
        let mut read = orcher_sdk_core::client::StreamRead::default();
        read.chunks = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let mut chunk = orcher_sdk_core::client::StreamChunk::default();
                chunk.offset = first + i as u64;
                chunk.data = serde_json::to_vec(v).unwrap();
                chunk
            })
            .collect();
        read.next_offset = first + values.len() as u64;
        read.closed = closed;
        read.run_id = run_id.into();
        read.successor_run_id = successor.into();
        read
    }

    fn reader() -> StreamReader {
        let connection = orcher_sdk_core::client::Connection::lazy(
            orcher_sdk_core::client::ConnectOptions::new("http://127.0.0.1:1"),
        )
        .unwrap();
        StreamReader::new(
            Source::Run {
                client: Box::new(connection.workflow_client()),
                workflow_id: "chat-1".into(),
                run_id: None,
                follow_runs: true,
            },
            "tokens",
        )
    }

    fn values(reader: &mut StreamReader) -> Vec<(String, u64, String)> {
        reader
            .buffered
            .drain(..)
            .map(|c| (c.run_id.clone(), c.offset, c.value().unwrap()))
            .collect()
    }

    #[tokio::test]
    async fn a_run_stream_goes_on_into_the_run_that_continues_it() {
        let mut stream = reader();
        stream.take(read(0, &["Good", " day"], true, "run-1", ""));
        assert_eq!(
            values(&mut stream),
            [
                ("run-1".into(), 0, "Good".into()),
                ("run-1".into(), 1, " day".into())
            ]
        );
        assert_eq!(stream.next_offset(), 2);
        stream.take(read(2, &[], true, "run-1", "run-2"));
        assert!(!stream.closed);
        assert_eq!(stream.next_offset(), 0);
        assert!(matches!(&stream.source, Source::Run { run_id: Some(r), .. } if r == "run-2"));
        stream.take(read(0, &[], true, "run-2", ""));
        assert!(stream.closed);
    }

    #[tokio::test]
    async fn a_reader_can_stay_on_its_run_and_waits_out_an_empty_read() {
        let mut stream = reader().this_run_only().from_offset(7);
        assert_eq!(stream.next_offset(), 7);
        stream.take(read(7, &[], false, "run-1", ""));
        assert!(
            !stream.closed,
            "an empty read that is not closed waits again"
        );
        stream.take(read(7, &[], true, "run-1", "run-2"));
        assert!(stream.closed);
    }
}
