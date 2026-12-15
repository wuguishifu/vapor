//! One client's connection: reading its commands, running them, and writing the replies.
//!
//! This is where the two rules about large values are kept on the network side. A value on its
//! way in goes from the socket straight into the store's chunks, and a value on its way out
//! goes from the chunks straight to the socket. The read and write buffers hold everything
//! else, and stay small.

use std::future::Future;
use std::io::{self, IoSlice};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::debug;
use vapor_resp::{Limits, RequestDecoder, RequestEvent};
use vapor_store::{BlobWriter, Reservation};

use crate::client::{Client, ClientEntry};
use crate::command::registry::{self, Lookup};
use crate::command::{Arg, Flags};
use crate::dispatch::{self, Refusal};
use crate::reply::{self, Streamed};
use crate::server::Shared;

/// How much of a refused argument is kept: what Redis shows of one in an error message.
const REFUSED_ARG_SHOWN: usize = 128;

/// How many chunks of a value one write is offered at once.
const MAX_WRITE_SLICES: usize = 16;

pub(crate) struct Connection {
    stream: TcpStream,
    server: Arc<Shared>,
    client: Client,
    entry: Arc<ClientEntry>,
    decoder: RequestDecoder,
    /// Input that hasn't been decoded yet.
    read_buf: BytesMut,
    /// The most room `read_buf` has had since it was last replaced.
    read_peak: usize,
    /// Replies that haven't been written yet.
    write_buf: BytesMut,
    /// The arguments read so far of the command that's arriving, out of `expected`.
    args: Vec<Arg>,
    expected: usize,
    /// Set if one of those arguments was too long to buffer and wasn't taken into the store.
    refusal: Option<Refusal>,
    /// The values in the reply being written that are too long to copy into `write_buf`.
    streamed: Vec<Streamed>,
    /// The commands this connection has run, for `INFO`. Kept here and copied to `entry`,
    /// which other connections read. Bytes read and written are counted in `entry` directly.
    counts: Counts,
}

#[derive(Default)]
struct Counts {
    commands: u64,
    error_replies: u64,
}

/// How a connection came to its end.
enum End {
    /// The client closed it or sat idle too long, or the server is stopping.
    Gone,
    /// The server is closing it, having sent a last reply.
    Closed,
}

/// Takes a connection off the server's list when its task ends, however it ends.
struct Listed {
    server: Arc<Shared>,
    id: u64,
}

impl Drop for Listed {
    fn drop(&mut self) {
        self.server.clients.remove(self.id);
    }
}

impl Connection {
    /// `entry` is already on the server's list of clients.
    pub(crate) fn new(
        stream: TcpStream,
        server: Arc<Shared>,
        entry: Arc<ClientEntry>,
        authenticated: bool,
    ) -> Connection {
        let read_buffer = server.config.tuning.read_buffer;
        let mut connection = Connection {
            stream,
            client: Client::new(Arc::clone(&entry), authenticated),
            entry,
            decoder: RequestDecoder::new(Limits::DEFAULT),
            read_buf: BytesMut::with_capacity(read_buffer),
            read_peak: read_buffer,
            write_buf: BytesMut::new(),
            args: Vec::new(),
            expected: 0,
            refusal: None,
            streamed: Vec::new(),
            counts: Counts::default(),
            server,
        };
        connection.decoder.set_limits(connection.limits());
        connection
    }

    /// Serves the client until it goes away, is closed for being idle, or the server stops.
    pub(crate) async fn run(mut self) {
        let id = self.entry.id;
        let _listed = Listed {
            server: Arc::clone(&self.server),
            id,
        };
        match self.serve().await {
            Ok(End::Gone) => debug!(id, "connection closed"),
            Ok(End::Closed) => {
                debug!(id, "closing the connection");
                self.linger().await;
            }
            Err(error) => debug!(id, %error, "connection lost"),
        }
        self.publish_counts();
    }

    async fn serve(&mut self) -> io::Result<End> {
        loop {
            // Run every command the buffer holds before writing anything, so a pipeline of a
            // thousand commands is answered in a few writes.
            loop {
                let event = match self.decoder.decode(&mut self.read_buf) {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(error) => {
                        // Redis's reply, after the replies to whatever came before, and then
                        // the connection is closed: there's no telling where the next command
                        // starts.
                        error.write_reply(&mut self.write_buf);
                        self.counts.error_replies += 1;
                        self.flush().await?;
                        return Ok(End::Closed);
                    }
                };
                match event {
                    RequestEvent::Start { argc } => self.expected = argc,
                    RequestEvent::Arg(arg) => self.args.push(Arg::Inline(arg)),
                    RequestEvent::LargeArg { len } => {
                        if !self.large_arg(len).await? {
                            return Ok(End::Gone);
                        }
                    }
                }
                if self.expected != 0 && self.args.len() == self.expected {
                    self.execute().await?;
                    if self.client.is_closing() {
                        self.flush().await?;
                        return Ok(End::Closed);
                    }
                    // A client that sends without reading can't make the write buffer grow
                    // without bound: past the mark, nothing more runs until it's written.
                    if self.write_buf.len() >= self.server.config.tuning.write_buffer_high_water {
                        self.flush().await?;
                    }
                }
            }
            self.flush().await?;
            if !self.fill().await? {
                return Ok(End::Gone);
            }
            // Another connection's CONFIG SET may have changed what this one may send.
            self.refresh_limits();
        }
    }

    /// Ends a connection the server is closing itself (after `QUIT`, or input that isn't the
    /// protocol) so that its last reply arrives.
    ///
    /// Closing a socket that still has input waiting resets the connection, and a reset can
    /// overtake the reply. So the server says it's done sending, and then reads and throws away
    /// what the client sends until the client closes too, for a moment at most.
    async fn linger(&mut self) {
        const PATIENCE: Duration = Duration::from_secs(1);
        const DISCARDED_AT_MOST: usize = 1024 * 1024;
        if self.server.is_stopping() || self.stream.shutdown().await.is_err() {
            return;
        }
        let patience = tokio::time::sleep(PATIENCE);
        tokio::pin!(patience);
        let mut discarded = 0;
        while discarded < DISCARDED_AT_MOST {
            self.read_buf.clear();
            tokio::select! {
                () = &mut patience => break,
                () = self.entry.wake.notified() => {
                    if self.server.is_stopping() {
                        break;
                    }
                }
                read = self.stream.read_buf(&mut self.read_buf) => match read {
                    Ok(0) | Err(_) => break,
                    Ok(n) => discarded += n,
                },
            }
        }
    }

    /// Runs the command that has just arrived and queues its reply.
    async fn execute(&mut self) -> io::Result<()> {
        let args = std::mem::take(&mut self.args);
        let refusal = self.refusal.take();
        self.expected = 0;

        // The handler runs here, start to finish, with no await: whatever locks it takes are
        // released before anything is written.
        let reply = dispatch::dispatch(&self.server, &mut self.client, &args, refusal);

        self.counts.commands += 1;
        if reply.is_error() {
            self.counts.error_replies += 1;
        }
        reply::encode_reply(
            reply,
            self.client.protocol(),
            self.server.config.tuning.inline_blob_max,
            &mut self.write_buf,
            &mut self.streamed,
        );

        // Let go of the arguments before a long reply is written. A value that was only an
        // argument (ECHO's) is then held by the reply alone, which frees it as it's sent.
        self.args = args;
        self.args.clear();
        if !self.streamed.is_empty() {
            self.write_streamed().await?;
        }

        // The command may have changed what the next one is allowed to be: AUTH lifts the
        // limits on an unauthenticated connection, and CONFIG SET can change them for all.
        self.refresh_limits();
        // So that `INFO` counts every command before the one that asks.
        self.publish_counts();
        Ok(())
    }

    fn refresh_limits(&mut self) {
        let limits = self.limits();
        if *self.decoder.limits() != limits {
            self.decoder.set_limits(limits);
        }
    }

    /// What the decoder accepts from this connection right now.
    fn limits(&self) -> Limits {
        let base = if self.server.auth_required(&self.client) {
            Limits::UNAUTHENTICATED
        } else {
            Limits::DEFAULT
        };
        Limits {
            large_arg_threshold: self.server.config.tuning.large_arg_threshold,
            max_bulk_len: match self.server.settings.proto_max_bulk_len() {
                0 => u64::MAX,
                len => len,
            },
            ..base
        }
    }

    /// Takes the `len` bytes of an argument too long to buffer: into the store if the command
    /// takes a value there, and nowhere otherwise. Either way exactly `len` bytes are consumed,
    /// so the connection stays in step. Returns whether the connection is still open.
    async fn large_arg(&mut self, len: u64) -> io::Result<bool> {
        // The rest of the argument may be a long time coming. The replies to the commands that
        // came before it in the same read shouldn't wait for it.
        let whole = (self.read_buf.len() as u64).saturating_sub(2) >= len;
        if !whole && !self.write_buf.is_empty() {
            self.flush().await?;
        }
        match self.admit(len) {
            Ok(reservation) => {
                let mut writer = BlobWriter::new(self.server.memory(), reservation, len);
                // What has been read already comes first.
                let buffered = (self.read_buf.len() as u64).min(len) as usize;
                writer.write(&self.read_buf[..buffered]);
                self.read_buf.advance(buffered);
                // The rest goes from the socket into the value's chunks, with no buffer in
                // between. A read is never offered more room than the value has left, so it
                // can't take bytes that belong to what follows.
                while writer.remaining() > 0 {
                    if self.server.is_stopping() {
                        return Ok(false);
                    }
                    let read = self.stream.read(writer.buf());
                    match patiently(&self.server, &self.entry, Wait::ForInput, read).await? {
                        // The client is gone, or has stalled. Dropping the writer frees what
                        // had arrived and gives the reservation back.
                        None | Some(0) => return Ok(false),
                        Some(n) => {
                            writer.advance(n);
                            self.entry.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
                            self.entry.touch(self.server.uptime_ms());
                        }
                    }
                }
                self.args.push(Arg::Large(writer.finish()));
            }
            Err(refusal) => {
                let Some(shown) = self.discard(len).await? else {
                    return Ok(false);
                };
                self.args.push(Arg::Inline(shown));
                self.refusal.get_or_insert(refusal);
            }
        }
        // The argument isn't whole until the two bytes after it are here as well. The decoder
        // takes them next; waiting for them now means a command never runs before all of it
        // has arrived.
        while self.read_buf.len() < 2 {
            if !self.fill().await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Decides whether the large argument arriving now is accepted, and reserves its room in
    /// the store if it is.
    fn admit(&self, len: u64) -> Result<Reservation, Refusal> {
        // One refused argument fails the command. There's no use storing the rest of it.
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        let index = self.args.len();
        // The command's name is known by now, unless this is it.
        let Some(name) = self.args.first() else {
            return Err(Refusal::Moot);
        };
        let second = self.args.get(1).and_then(Arg::inline);
        let Lookup::Found(spec) = registry::lookup_words(name.bytes(), second) else {
            return Err(Refusal::Moot);
        };
        if !spec.arity_allows(self.expected) {
            return Err(Refusal::Moot);
        }
        if self.server.auth_required(&self.client) && !spec.flags.contains(Flags::NO_AUTH) {
            return Err(Refusal::Moot);
        }
        if !spec.large_args.allows(index) {
            return Err(Refusal::NotAValue);
        }
        // Counted before its first byte is read. If there's no room the store makes what it
        // can first, by dropping the keys that have expired. This is between commands, so no
        // guard or gate is held, and nothing is awaited while the store works.
        self.server
            .store
            .reserve(len)
            .map_err(|_| Refusal::OutOfMemory)
    }

    /// Reads `len` bytes of an argument and throws them away, but for the first few, which an
    /// error message may show. `None` if the connection ended first.
    async fn discard(&mut self, len: u64) -> io::Result<Option<Bytes>> {
        let mut shown = Vec::new();
        let mut left = len;
        loop {
            let available = (self.read_buf.len() as u64).min(left) as usize;
            let keep = available.min(REFUSED_ARG_SHOWN - shown.len());
            shown.extend_from_slice(&self.read_buf[..keep]);
            self.read_buf.advance(available);
            left -= available as u64;
            if left == 0 {
                return Ok(Some(Bytes::from(shown)));
            }
            if !self.fill().await? {
                return Ok(None);
            }
        }
    }

    /// Reads more input into the read buffer. `false` means the connection is over: the client
    /// closed it or sat idle too long, or the server is stopping.
    async fn fill(&mut self) -> io::Result<bool> {
        if self.server.is_stopping() {
            return Ok(false);
        }
        let room = self.server.config.tuning.read_buffer;
        make_room(&mut self.read_buf, &mut self.read_peak, room);
        self.entry
            .set_read_buffer(self.read_buf.len(), self.read_peak - self.read_buf.len());
        let read = self.stream.read_buf(&mut self.read_buf);
        match patiently(&self.server, &self.entry, Wait::ForInput, read).await? {
            None | Some(0) => Ok(false),
            Some(n) => {
                self.entry.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
                self.entry.touch(self.server.uptime_ms());
                Ok(true)
            }
        }
    }

    /// Writes every reply in the write buffer.
    async fn flush(&mut self) -> io::Result<()> {
        if !self.write_buf.is_empty() {
            let write = self.stream.write_all(&self.write_buf);
            patiently(&self.server, &self.entry, Wait::ForOutput, write)
                .await?
                .ok_or(io::ErrorKind::TimedOut)?;
            self.entry
                .bytes_out
                .fetch_add(self.write_buf.len() as u64, Ordering::Relaxed);
            self.entry.touch(self.server.uptime_ms());
            self.write_buf.clear();
            let high_water = self.server.config.tuning.write_buffer_high_water;
            if self.write_buf.capacity() > high_water.saturating_mul(4) {
                // One long reply made the buffer grow. Don't keep it that way.
                self.write_buf = BytesMut::new();
            }
        }
        self.publish_counts();
        Ok(())
    }

    /// Writes the reply that was just encoded, as far as its last streamed value. For each:
    /// what precedes it in the write buffer (earlier replies, then its own header), and then
    /// the value itself from the store's chunks, a few of them per write.
    async fn write_streamed(&mut self) -> io::Result<()> {
        let mut written = 0;
        for Streamed { at, mut reader } in self.streamed.drain(..) {
            let mut before = &self.write_buf[written..at];
            while !before.is_empty() || reader.has_remaining() {
                let mut slices = [IoSlice::new(&[]); MAX_WRITE_SLICES];
                let mut count = 0;
                if !before.is_empty() {
                    slices[0] = IoSlice::new(before);
                    count = 1;
                }
                count += reader.chunks_vectored(&mut slices[count..]);
                let write = self.stream.write_vectored(&slices[..count]);
                let n = patiently(&self.server, &self.entry, Wait::ForOutput, write)
                    .await?
                    .ok_or(io::ErrorKind::TimedOut)?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                let from_buffer = n.min(before.len());
                before = &before[from_buffer..];
                // Advancing lets go of each chunk as it's finished, so a value that's no
                // longer stored is freed as it goes out.
                reader.advance(n - from_buffer);
                self.entry.bytes_out.fetch_add(n as u64, Ordering::Relaxed);
                self.entry.touch(self.server.uptime_ms());
            }
            written = at;
        }
        self.write_buf.advance(written);
        Ok(())
    }

    fn publish_counts(&self) {
        let entry = &self.entry;
        entry
            .commands
            .store(self.counts.commands, Ordering::Relaxed);
        entry
            .error_replies
            .store(self.counts.error_replies, Ordering::Relaxed);
    }
}

/// Readies the read buffer for a read of up to `room` bytes.
///
/// A command with long arguments makes the buffer grow, since an argument under the
/// large-argument threshold has to be whole before it's handed out. `peak` remembers how far it
/// has grown. Once it's empty again a buffer that grew past four reads' worth is replaced by a
/// fresh one, so one such command doesn't leave every connection that ever sent one holding a
/// megabyte for as long as it stays open.
fn make_room(buf: &mut BytesMut, peak: &mut usize, room: usize) {
    if buf.is_empty() && *peak > room.saturating_mul(4) {
        *buf = BytesMut::with_capacity(room);
        *peak = buf.capacity();
        return;
    }
    // Once every argument sliced from the buffer has been dropped, this reuses its allocation
    // from the start rather than making a new one.
    buf.reserve(room);
    *peak = (*peak).max(buf.capacity());
}

/// What a connection is waiting on its socket for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// More of the client's input. Nothing is in flight, so a server that's stopping doesn't
    /// wait any longer.
    ForInput,
    /// Room to write a reply. A reply in flight is finished even while the server stops.
    ForOutput,
}

/// Waits for `io`, but not for ever: `None` means the wait was given up, because the
/// connection sat idle for longer than `timeout` allows, or the server is stopping and this was
/// a wait for input.
///
/// The idle timeout applies to writes too. A client that stops reading its reply is as idle as
/// one that stops sending, and holds more.
async fn patiently<T>(
    server: &Shared,
    entry: &ClientEntry,
    wait: Wait,
    io: impl Future<Output = io::Result<T>>,
) -> io::Result<Option<T>> {
    tokio::pin!(io);
    loop {
        // Read each time round: CONFIG SET can change it while this waits, and wakes the
        // connection so that it looks. Idle time is counted from the last byte either way, so a
        // timeout set on a connection that has been quiet for longer closes it at once.
        let deadline = server.settings.timeout().map(|timeout| {
            let last_active = Duration::from_millis(entry.last_active_ms());
            tokio::time::Instant::from_std(server.started + last_active + timeout)
        });
        tokio::select! {
            biased;
            result = &mut io => return result.map(Some),
            () = entry.wake.notified() => {
                if wait == Wait::ForInput && server.is_stopping() {
                    return Ok(None);
                }
            }
            () = idle_until(deadline) => return Ok(None),
        }
    }
}

/// Resolves at `deadline`, or never if there's none.
async fn idle_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOM: usize = 1024;

    #[test]
    fn the_read_buffer_is_reused_while_it_stays_small() {
        let mut buf = BytesMut::with_capacity(ROOM);
        let mut peak = ROOM;
        let start = buf.as_ptr();
        for _ in 0..100 {
            make_room(&mut buf, &mut peak, ROOM);
            buf.extend_from_slice(&[b'x'; 700]);
            // Arguments are slices of the buffer, dropped once their command has run.
            let args = [buf.split_to(300).freeze(), buf.split_to(400).freeze()];
            drop(args);
        }
        make_room(&mut buf, &mut peak, ROOM);
        assert!(buf.capacity() >= ROOM);
        assert!(peak <= 4 * ROOM, "the buffer grew to {peak}");
        // Still the allocation it started with.
        let end = start.wrapping_add(peak);
        assert!((start..end).contains(&buf.as_ptr()));
    }

    #[test]
    fn the_read_buffer_does_not_stay_huge_after_one_long_command() {
        let mut buf = BytesMut::with_capacity(ROOM);
        let mut peak = ROOM;
        // An argument of a megabyte arrives a read at a time.
        while buf.len() < 1024 * 1024 {
            make_room(&mut buf, &mut peak, ROOM);
            let read = buf.capacity() - buf.len();
            buf.extend_from_slice(&vec![b'x'; read.min(64 * 1024)]);
        }
        assert!(peak >= 1024 * 1024);
        let huge = buf.as_ptr();
        let huge_end = huge.wrapping_add(buf.capacity());

        // It isn't replaced while it still holds input.
        let arg = buf.split_to(buf.len() - 10).freeze();
        make_room(&mut buf, &mut peak, ROOM);
        assert!(peak >= 1024 * 1024);
        drop(arg);
        buf.advance(10);

        // Once it's empty, it is.
        make_room(&mut buf, &mut peak, ROOM);
        assert!(buf.capacity() >= ROOM);
        assert!(buf.capacity() <= 4 * ROOM);
        assert_eq!(peak, buf.capacity());
        assert!(
            !(huge..huge_end).contains(&buf.as_ptr()),
            "the buffer is still the megabyte it grew to"
        );
    }
}
