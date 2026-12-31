//! A World's streams and their write sessions.

use super::*;
use futures_util::stream::BoxStream;
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// A World's streams, the Workflow SDK's `Streamer` interface.
pub trait Streamer: Send + Sync {
    /// The World's streams.
    fn streams(&self) -> &dyn Streams;
}

impl<W: Streamer + ?Sized> Streamer for Arc<W> {
    fn streams(&self) -> &dyn Streams {
        (**self).streams()
    }
}

/// The sentinel of a write refused because its stream takes no more chunks,
/// from a backend whose refusal fails the writing step without a retry.
pub(crate) const STREAM_UNWRITABLE: &str = "stream_unwritable";

/// A World's streams.
pub trait Streams: Send + Sync {
    /// Appends chunks to a run's stream.
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Closes a run's stream: readers see it done once they have its chunks.
    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Reads a page of a stream's chunks.
    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>>;

    /// Reads a stream's last index and whether it is closed.
    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>>;

    /// Lists the names of a run's streams.
    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>>;

    /// Returns a writer of one stream with a transport of the World's own,
    /// such as a socket held for the writer's lifetime, for a writer that
    /// writes the stream many times. It gives the writer no exclusive hold
    /// on the stream. `None`, the default, means the World has none, and
    /// [`create_stream_write_session`] writes through
    /// [`write_multi`](Streams::write_multi) and [`close`](Streams::close).
    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Reads a stream from the chunk at `start_index`, negative to count back
    /// from its end, over a transport of the World's own that stays open for
    /// the read, as the Workflow SDK's `streams.get` does. `None`, the
    /// default, means the World has none, and a reader reads pages with
    /// [`get_chunks`](Streams::get_chunks).
    #[doc(hidden)]
    fn open_read(&self, run_id: &RunId, name: &str, start_index: i64) -> Option<OpenRead> {
        let _ = (run_id, name, start_index);
        None
    }
}

/// The chunks of an [`open_read`](Streams::open_read) as they arrive. It ends
/// once the stream is closed and read; after an error it can be polled again,
/// and reads on after the last chunk. Dropping it stops the read.
#[doc(hidden)]
pub type OpenRead = BoxStream<'static, Result<Vec<StreamChunk>, WorldError>>;

/// The stream a write session writes, and its writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamsCreateWriteSessionInput {
    /// The run.
    pub run_id: RunId,
    /// The stream's name.
    pub name: String,
    /// The writer, for observability and to deduplicate a write sent again,
    /// such as `wrtr_` and a ULID.
    pub writer_id: String,
}

/// Appends to one stream on behalf of one writer, which other writers of
/// the stream do not wait for, as the Workflow SDK's `StreamWriteSession`
/// does. After [`dispose`](StreamWriteSession::dispose) or
/// [`close`](StreamWriteSession::close) it accepts no more writes.
pub trait StreamWriteSession: Send {
    /// Appends chunks in order. A closed stream drops them, or refuses
    /// them with a conflict, as [`Streams::write_multi`] does.
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Gives up the transport of an idle writer, leaving the stream open. The
    /// writer can still write and close, such as over stateless requests.
    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Gives up the writer and its transport after a failed write, without
    /// closing the stream.
    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Closes the stream for every writer and gives up the writer.
    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>>;

    /// The session as a [`StreamWriteDeduper`], when its World records what
    /// each writer has stored. `None` by default.
    fn deduper(&mut self) -> Option<&mut dyn StreamWriteDeduper> {
        None
    }

    /// Where the socket of a session that has one stands, for tests to wait
    /// on.
    #[cfg(test)]
    fn socket(&self) -> crate::worlds::SocketStatus {
        crate::worlds::SocketStatus::None
    }
}

/// Where a session's stream socket stands.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq)]
#[cfg_attr(not(feature = "handlers"), allow(dead_code))]
pub enum SocketStatus {
    None,
    /// It is being opened.
    Dialing,
    /// Its dial ended: it is open, or was declined.
    Dialed,
    /// The server drained or ended it since.
    Ended,
}

/// A [`StreamWriteSession`] of a World that records what each writer has
/// stored. An [`rpc::Server`](crate::rpc::Server) writes through it, and its
/// answers tell a client that it can send a write again.
pub trait StreamWriteDeduper: Send {
    /// [`write`](StreamWriteSession::write), but appends only the chunks the
    /// session's writer has not stored before, in this session or another.
    /// `chunk_seq` is the writer's position of the first of them: how many
    /// chunks it wrote before. Returns whether it had stored them all.
    fn write_dedupe(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<bool, WorldError>>;
}

/// Returns a writer of a stream of `world`: the World's own when its
/// [`Streams::create_write_session`] has one, and otherwise one that writes
/// through [`Streams::write_multi`] and [`Streams::close`].
pub async fn create_stream_write_session(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
) -> Result<Box<dyn StreamWriteSession>, WorldError> {
    if let Some(session) = world.streams().create_write_session(input.clone()).await? {
        return Ok(session);
    }
    Ok(direct_write_session(world, input))
}

/// Returns a writer that writes through `world`'s
/// [`Streams::write_multi`] and [`Streams::close`].
pub(crate) fn direct_write_session(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
) -> Box<dyn StreamWriteSession> {
    Box::new(DirectWriteSession {
        world,
        stream: StreamsCloseInput {
            run_id: input.run_id,
            name: input.name,
        },
        done: false,
    })
}

/// A writer's position in a stream: a [`StreamWriteDeduper`] stores only
/// the chunks past those the writer has stored.
#[cfg(any(feature = "local", feature = "postgres"))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterPosition<'a> {
    /// The writer's ID.
    pub(crate) writer_id: &'a str,
    /// How many chunks the writer wrote before the ones it writes now.
    pub(crate) chunk_seq: usize,
}

#[cfg(any(feature = "local", feature = "postgres"))]
impl WriterPosition<'_> {
    /// How many of `chunks` the writer stored before, of the `stored` it
    /// has in all.
    pub(crate) fn duplicates(&self, stored: i64, chunks: usize) -> usize {
        usize::try_from(stored)
            .unwrap_or(0)
            .saturating_sub(self.chunk_seq)
            .min(chunks)
    }
}

/// Writes chunks from a position of one writer, as
/// [`StreamWriteDeduper::write_dedupe`] does.
#[cfg(any(feature = "local", feature = "postgres"))]
type WriteDedupe =
    Box<dyn Fn(usize, Vec<Payload>) -> BoxFuture<'static, Result<bool, WorldError>> + Send>;

/// Returns `world`'s direct writer as a [`StreamWriteDeduper`] that writes
/// with `write_dedupe`.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn deduping_write_session(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
    write_dedupe: WriteDedupe,
) -> Box<dyn StreamWriteSession> {
    Box::new(DedupingWriteSession {
        direct: direct_write_session(world, input),
        write_dedupe,
    })
}

#[cfg(any(feature = "local", feature = "postgres"))]
struct DedupingWriteSession {
    direct: Box<dyn StreamWriteSession>,
    write_dedupe: WriteDedupe,
}

#[cfg(any(feature = "local", feature = "postgres"))]
impl StreamWriteSession for DedupingWriteSession {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.write(chunks)
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.release()
    }

    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.dispose()
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.close()
    }

    fn deduper(&mut self) -> Option<&mut dyn StreamWriteDeduper> {
        Some(self)
    }
}

#[cfg(any(feature = "local", feature = "postgres"))]
impl StreamWriteDeduper for DedupingWriteSession {
    fn write_dedupe(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<bool, WorldError>> {
        (self.write_dedupe)(chunk_seq, chunks)
    }
}

/// A writer through a World's stateless stream calls.
struct DirectWriteSession {
    world: Arc<dyn World>,
    stream: StreamsCloseInput,
    done: bool,
}

impl StreamWriteSession for DirectWriteSession {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            if chunks.is_empty() {
                return Ok(());
            }
            let input = StreamsWriteMultiInput {
                run_id: self.stream.run_id.clone(),
                name: self.stream.name.clone(),
                chunks,
            };
            self.world.streams().write_multi(input).await
        })
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.done = true;
        Box::pin(std::future::ready(Ok(())))
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            self.world.streams().close(self.stream.clone()).await?;
            self.done = true;
            Ok(())
        })
    }
}

fn writer_done() -> WorldError {
    world_error(WorldErrorCode::Internal, "stream writer is done")
}
