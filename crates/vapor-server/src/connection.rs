//! One client's connection: reading its commands, running them, and writing the replies.
//!
//! This is where the two rules about large values are kept on the network side. A value on its
//! way in goes from the socket straight into the store's chunks, and a value on its way out
//! goes from the chunks straight to the socket. The read buffer holds everything else that
//! arrives, and stays small.
//!
//! It's also where a connection is kept from ever waiting for its client to read. A client may
//! write a whole pipeline before it reads the first reply, and while it's writing it reads
//! nothing: a server that waited to write to it would wait for ever, and so would the client.
//! So a reply the socket won't take yet stays queued, in order, and the connection goes on
//! reading and running commands. Every wait on the socket is a wait on both directions: for
//! input while the queue is written ([`Connection::receive`]), or for the queue to empty while
//! input is thrown away ([`Connection::drain`]).

use std::convert::Infallible;
use std::io::{self, IoSlice};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::task::coop::has_budget_remaining;
use tokio::time::Instant;
use tracing::{debug, warn};
use vapor_resp::{Limits, RequestDecoder, RequestEvent};
use vapor_store::{BlobWriter, Reservation};

use crate::client::{Client, ClientEntry};
use crate::command::registry::{self, Lookup};
use crate::command::{Arg, Flags};
use crate::config::Tuning;
use crate::dispatch::{self, Refusal};
use crate::reply::Output;
use crate::server::Shared;

/// How much of a refused argument is kept: what Redis shows of one in an error message.
const REFUSED_ARG_SHOWN: usize = 128;

/// How many pieces of what's waiting one write is offered at once: blocks of replies, and
/// chunks of values.
const MAX_WRITE_SLICES: usize = 16;

/// How much a connection that's being closed reads and throws away, while its last replies wait
/// for the socket and after they've gone to it. Redis reads as much as its
/// `client-query-buffer-limit` allows from a client whose last reply is waiting, which is this
/// by default, and then gives up on the client.
const DISCARDED_WHILE_CLOSING: u64 = 1024 * 1024 * 1024;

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
    out: Outbound,
    /// How much the connection has done since it last waited, or let the others go first.
    pace: Pace,
    /// How much of what the client sent has been thrown away unread, which is what happens to
    /// it once the connection takes no more commands.
    discarded: u64,
    /// The arguments read so far of the command that's arriving, out of `expected`.
    args: Vec<Arg>,
    expected: usize,
    /// Set if one of those arguments was too long to buffer and wasn't taken into the store.
    refusal: Option<Refusal>,
}

/// How a connection came to its end.
enum End {
    /// The client closed it or sat idle too long, or the server is stopping.
    Gone,
    /// The server is closing it, having sent a last reply.
    Closed,
    /// It had this many bytes of replies waiting, which is more than
    /// `client-output-buffer-limit` allows.
    OverLimit(u64),
    /// Its socket failed.
    Lost(io::Error),
}

impl From<io::Error> for End {
    fn from(error: io::Error) -> End {
        End::Lost(error)
    }
}

/// Where a read from the socket puts what it reads.
enum Dest<'a> {
    /// In the read buffer, to be decoded.
    Buffer,
    /// In a chunk of the value that's arriving.
    Chunk(&'a mut [u8]),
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
        let tuning = &server.config.tuning;
        let mut connection = Connection {
            stream,
            client: Client::new(Arc::clone(&entry), authenticated),
            entry,
            decoder: RequestDecoder::new(Limits::DEFAULT),
            read_buf: BytesMut::with_capacity(tuning.read_buffer),
            read_peak: tuning.read_buffer,
            out: Outbound {
                output: Output::new(tuning.write_buffer_high_water),
                over_soft_since: None,
            },
            pace: Pace::new(tuning),
            discarded: 0,
            args: Vec::new(),
            expected: 0,
            refusal: None,
            server,
        };
        connection.decoder.set_limits(connection.limits());
        connection
    }

    /// Serves the client until it goes away, is closed for being idle or for not taking its
    /// replies, or the server stops.
    pub(crate) async fn run(mut self) {
        let id = self.entry.id;
        let _listed = Listed {
            server: Arc::clone(&self.server),
            id,
        };
        let Err(end) = self.serve().await;
        match end {
            End::Gone => debug!(id, "connection closed"),
            End::Closed => {
                debug!(id, "closing the connection");
                self.linger().await;
            }
            End::OverLimit(queued) => {
                // Said as loudly as Redis says it: a client was cut off with replies unsent,
                // and whoever runs the server should hear of it.
                warn!(
                    id,
                    queued,
                    "closed a connection: its unsent replies passed the output buffer limit"
                );
                let stats = &self.server.stats;
                stats
                    .output_limit_disconnections
                    .fetch_add(1, Ordering::Relaxed);
            }
            End::Lost(error) => debug!(id, %error, "connection lost"),
        }
    }

    async fn serve(&mut self) -> Result<Infallible, End> {
        loop {
            // Run every command the buffer holds before going back to the socket, so a pipeline
            // of a thousand commands is answered in a few writes.
            loop {
                let event = match self.decoder.decode(&mut self.read_buf) {
                    Ok(Some(event)) => event,
                    Ok(None) => break,
                    Err(error) => {
                        // Redis's reply, after the replies to whatever came before, and then
                        // the connection is closed: there's no telling where the next command
                        // starts.
                        self.out.output.push_with(|out| error.write_reply(out));
                        self.entry.count_error_reply();
                        return Err(self.close().await);
                    }
                };
                match event {
                    RequestEvent::Start { argc } => self.expected = argc,
                    RequestEvent::Arg(arg) => self.args.push(Arg::Inline(arg)),
                    RequestEvent::LargeArg { len } => self.large_arg(len).await?,
                }
                if self.expected != 0 && self.args.len() == self.expected {
                    self.execute();
                    if self.client.is_closing() {
                        return Err(self.close().await);
                    }
                    if self.out.output.is_high() {
                        self.relieve()?;
                    }
                    // A pipeline that never runs dry never has to wait for its socket. It
                    // lets the other connections go first every so many commands.
                    self.pace.ran_command();
                    self.pace.give_way().await;
                }
            }
            self.fill().await?;
            // Another connection's CONFIG SET may have changed what this one may send.
            self.refresh_limits();
        }
    }

    /// Ends a connection the server is closing itself (after `QUIT`, or input that isn't the
    /// protocol): sends what's waiting, the last reply included.
    async fn close(&mut self) -> End {
        match self.drain().await {
            Ok(()) => End::Closed,
            Err(end) => end,
        }
    }

    /// Ends a connection that will get no more input, because its client has finished sending
    /// or the server is stopping. The replies to what did arrive are still sent.
    async fn hang_up(&mut self) -> End {
        match self.drain().await {
            Ok(()) => End::Gone,
            Err(end) => end,
        }
    }

    /// Lets a connection the server has closed itself go so that its last reply arrives.
    ///
    /// Closing a socket that still has input waiting resets the connection, and a reset can
    /// overtake the reply. So the server says it's done sending, and then reads and throws away
    /// what the client sends until the client closes too, for a moment at most.
    ///
    /// It throws away as much here as it would have with the reply still waiting, less what it
    /// already has. The reply may be the last of a few, all of them in the socket's buffer
    /// the moment they were queued, with megabytes of pipeline behind the command that ended
    /// the connection and the client still writing them. Giving up on that client after less
    /// would lose it the replies for the sake of where the socket's buffer happened to end.
    async fn linger(&mut self) {
        const PATIENCE: Duration = Duration::from_secs(1);
        let room = self.server.config.tuning.read_buffer;
        if self.server.is_stopping()
            || tokio::io::AsyncWriteExt::shutdown(&mut self.stream)
                .await
                .is_err()
        {
            return;
        }
        let patience = tokio::time::sleep(PATIENCE);
        tokio::pin!(patience);
        while self.discarded <= DISCARDED_WHILE_CLOSING {
            self.pace.give_way().await;
            self.read_buf.clear();
            self.read_buf.reserve(room);
            tokio::select! {
                () = &mut patience => break,
                () = self.entry.wake.notified() => {
                    if self.server.is_stopping() {
                        break;
                    }
                }
                read = self.stream.read_buf(&mut self.read_buf) => match read {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        self.pace.moved(n);
                        self.discarded += n as u64;
                    }
                },
            }
        }
    }

    /// Runs the command that has just arrived and queues its reply.
    fn execute(&mut self) {
        let args = std::mem::take(&mut self.args);
        let refusal = self.refusal.take();
        self.expected = 0;

        // The handler runs here, start to finish: whatever locks it takes are released before
        // any of its reply is written. Dispatch counts the command and its errors for `INFO`
        // as Redis does, which isn't one of each per command that arrives: a refused command
        // isn't counted as run, and `EXEC` counts each command it runs.
        let reply = dispatch::dispatch(&self.server, &mut self.client, &args, refusal);

        // A value in the reply too long to copy is queued as a reader of its chunks, and goes
        // to the socket from them when its turn comes.
        self.out.output.push(
            reply,
            self.client.protocol(),
            self.server.config.tuning.inline_blob_max,
        );

        // Let go of the arguments now. A value that was only an argument (ECHO's) is then held
        // by the reply alone, which frees it as it's sent.
        self.args = args;
        self.args.clear();

        // The command may have changed what the next one is allowed to be: AUTH lifts the
        // limits on an unauthenticated connection, and CONFIG SET can change them for all.
        self.refresh_limits();
    }

    /// Makes room in the buffer the newest replies are in, which is full: gives the socket what
    /// it will take, and queues the rest.
    ///
    /// Nothing waits here. A client that's reading gets its replies as they're made and the
    /// queue stays empty. For one that isn't, the queue grows, and this is where it's held to
    /// `client-output-buffer-limit`: after the socket has been tried, so that only what it
    /// wouldn't take counts.
    fn relieve(&mut self) -> Result<(), End> {
        let (server, entry) = (&*self.server, &*self.entry);
        let written = self.out.write(&self.stream, server, entry)?;
        self.pace.moved(written);
        self.out.output.seal();
        self.out.check(server, entry)?;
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
    /// so the connection stays in step.
    ///
    /// The rest of the argument may be a long time coming. The replies to the commands that
    /// came before it don't wait for it: each wait for more of it sends what the socket takes
    /// of them.
    async fn large_arg(&mut self, len: u64) -> Result<(), End> {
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
                    match self.receive(Dest::Chunk(writer.buf())).await? {
                        Some(n) => writer.advance(n),
                        None => {
                            // The upload will never be whole, so its command never arrived.
                            // Dropping the writer frees what had come of it and gives the
                            // reservation back, before what's waiting is sent.
                            drop(writer);
                            return Err(self.hang_up().await);
                        }
                    }
                }
                self.args.push(Arg::Large(writer.finish()));
            }
            Err(refusal) => {
                let shown = self.discard(len).await?;
                self.args.push(Arg::Inline(shown));
                self.refusal.get_or_insert(refusal);
            }
        }
        // The argument isn't whole until the two bytes after it are here as well. The decoder
        // takes them next; waiting for them now means a command never runs before all of it
        // has arrived.
        while self.read_buf.len() < 2 {
            self.fill().await?;
        }
        Ok(())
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
        // can first, by dropping the keys that have expired and then evicting by the policy.
        // This is between commands, so no guard or gate is held, and nothing is awaited while
        // the store works.
        self.server
            .store
            .reserve(len)
            .map_err(|_| Refusal::OutOfMemory)
    }

    /// Reads `len` bytes of an argument and throws them away, but for the first few, which an
    /// error message may show.
    async fn discard(&mut self, len: u64) -> Result<Bytes, End> {
        let mut shown = Vec::new();
        let mut left = len;
        loop {
            let available = (self.read_buf.len() as u64).min(left) as usize;
            let keep = available.min(REFUSED_ARG_SHOWN - shown.len());
            shown.extend_from_slice(&self.read_buf[..keep]);
            self.read_buf.advance(available);
            left -= available as u64;
            if left == 0 {
                return Ok(Bytes::from(shown));
            }
            self.fill().await?;
        }
    }

    /// Reads more input into the read buffer.
    async fn fill(&mut self) -> Result<(), End> {
        let room = self.server.config.tuning.read_buffer;
        make_room(&mut self.read_buf, &mut self.read_peak, room);
        self.entry
            .set_read_buffer(self.read_buf.len(), self.read_peak - self.read_buf.len());
        match self.receive(Dest::Buffer).await? {
            Some(_) => Ok(()),
            None => Err(self.hang_up().await),
        }
    }

    /// Waits for input and reads it into `dest`, and meanwhile gives the socket what it will
    /// take of the replies that are waiting. Returns how many bytes arrived, or `None` if no
    /// more will be taken: the client has finished sending, or the server is stopping.
    ///
    /// This is the one place a connection waits for its client while it's serving it, and it
    /// waits for either direction. A reply the socket won't take doesn't hold up the next
    /// command, and an upload or a command that's slow to arrive doesn't hold up a reply.
    async fn receive(&mut self, dest: Dest<'_>) -> Result<Option<usize>, End> {
        let Connection {
            stream,
            read_buf,
            out,
            pace,
            server,
            entry,
            ..
        } = self;
        let (server, entry): (&Shared, &ClientEntry) = (server, entry);
        let (mut reader, writer) = stream.split();
        let stream: &TcpStream = writer.as_ref();
        // One read, polled across every turn of the loop until it has read something.
        let read = async {
            match dest {
                Dest::Buffer => reader.read_buf(read_buf).await,
                Dest::Chunk(chunk) => reader.read(chunk).await,
            }
        };
        tokio::pin!(read);
        loop {
            // A connection that's moving a large value never has to wait either: the socket
            // has more for it, or room for more, every time it looks. This is where it lets
            // the others go first, every so many bytes.
            pace.give_way().await;
            // A server that's stopping takes no more input: what hasn't arrived by now is
            // dropped, a command or an upload.
            if server.is_stopping() {
                return Ok(None);
            }
            let written = out.write(stream, server, entry)?;
            pace.moved(written);
            let soft_deadline = out.check(server, entry)?;
            if written > 0 && !out.output.is_empty() {
                // The socket hasn't refused anything yet, so what's waiting goes before more
                // is read. A client that takes its replies as they come never has more queued
                // for it than one read's worth of commands makes: the queue grows only for a
                // client that isn't reading, where the choice is that or waiting for ever.
                continue;
            }
            // Read each time round: CONFIG SET can change the timeout while this waits, and
            // wakes the connection so that it looks. Idle time is counted from the last byte
            // either way, so a timeout set on a connection that has been quiet for longer
            // closes it at once. A client that stops reading its replies is as idle as one
            // that stops sending, and holds more.
            let idle_deadline = idle_deadline(server, entry);
            let unsent = !out.output.is_empty();
            let wait = async {
                tokio::select! {
                    biased;
                    read = &mut read => read.map(Some).map_err(End::from),
                    writable = stream.writable(), if unsent => match writable {
                        Ok(()) => Ok(None),
                        Err(error) => Err(End::from(error)),
                    },
                    () = entry.wake.notified() => Ok(None),
                    () = until(idle_deadline) => Err(End::Gone),
                    () = until(soft_deadline) => Ok(None),
                }
            };
            let Some(count) = pace.through(wait).await? else {
                continue;
            };
            if count == 0 {
                return Ok(None);
            }
            entry.bytes_in.fetch_add(count as u64, Ordering::Relaxed);
            entry.touch(server.uptime_ms());
            pace.moved(count);
            return Ok(Some(count));
        }
    }

    /// Sends everything that's waiting, for a connection that takes no more commands: the
    /// server is closing it, its client has finished sending, or the server is stopping.
    ///
    /// What the client still sends is read and thrown away meanwhile. A client in the middle
    /// of writing a pipeline starts to read only once it has written all of it, so a server
    /// that stopped reading here would leave each side waiting for the other.
    ///
    /// A server that's stopping doesn't cut this short: a reply in flight is finished, for as
    /// long as the server waits for its connections.
    async fn drain(&mut self) -> Result<(), End> {
        let room = self.server.config.tuning.read_buffer;
        let Connection {
            stream,
            read_buf,
            out,
            pace,
            discarded,
            server,
            entry,
            ..
        } = self;
        let (server, entry): (&Shared, &ClientEntry) = (server, entry);
        let (mut reader, writer) = stream.split();
        let stream: &TcpStream = writer.as_ref();
        // Whether the client may still be sending.
        let mut sending = true;
        loop {
            pace.give_way().await;
            let written = out.write(stream, server, entry)?;
            pace.moved(written);
            let soft_deadline = out.check(server, entry)?;
            if out.output.is_empty() {
                return Ok(());
            }
            if written > 0 {
                continue;
            }
            let idle_deadline = idle_deadline(server, entry);
            // Nothing in the read buffer is wanted any more. It's where what's thrown away
            // is read to.
            read_buf.clear();
            read_buf.reserve(room);
            tokio::select! {
                biased;
                writable = stream.writable() => writable?,
                read = reader.read_buf(read_buf), if sending => match read? {
                    0 => sending = false,
                    n => {
                        entry.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
                        entry.touch(server.uptime_ms());
                        pace.moved(n);
                        *discarded += n as u64;
                        if *discarded > DISCARDED_WHILE_CLOSING {
                            return Err(End::Gone);
                        }
                    }
                },
                () = entry.wake.notified() => {}
                () = until(idle_deadline) => return Err(End::Gone),
                () = until(soft_deadline) => {}
            }
        }
    }
}

/// What a connection has still to send, and the watch kept on how much that is.
struct Outbound {
    output: Output,
    /// Since when `output` has held as much as the soft limit of `client-output-buffer-limit`
    /// allows, if it does now.
    over_soft_since: Option<Instant>,
}

impl Outbound {
    /// Gives the socket what it will take right now of what's waiting, in one write, and
    /// doesn't wait for it to take more. Returns how many bytes it took: none if nothing was
    /// waiting, or if the socket is full. Only a write it refuses outright says it's full, as
    /// far as the runtime knows, so after one it took it's worth offering it more.
    ///
    /// A value goes from its chunks, a few of them per write. Advancing past a chunk lets go
    /// of it, so a value that's no longer stored is freed as it goes out.
    fn write(
        &mut self,
        stream: &TcpStream,
        server: &Shared,
        entry: &ClientEntry,
    ) -> io::Result<usize> {
        if self.output.is_empty() {
            return Ok(0);
        }
        let mut slices = [IoSlice::new(&[]); MAX_WRITE_SLICES];
        let count = self.output.chunks_vectored(&mut slices);
        match stream.try_write_vectored(&slices[..count]) {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => {
                self.output.advance(written);
                entry.bytes_out.fetch_add(written as u64, Ordering::Relaxed);
                entry.touch(server.uptime_ms());
                Ok(written)
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Err(error) => Err(error),
        }
    }

    /// Notes what's waiting, for `CLIENT LIST`, and holds it to `client-output-buffer-limit`.
    ///
    /// `Err` if the connection has to be closed for it: as much is queued as the hard limit
    /// allows, or as much as the soft limit allows has been for its seconds on end. Otherwise
    /// the time at which those seconds will be up, if they're running.
    ///
    /// Called after the socket has been tried, so what it took doesn't count.
    fn check(&mut self, server: &Shared, entry: &ClientEntry) -> Result<Option<Instant>, End> {
        let queued = self.output.queued();
        entry.set_output(self.output.unsealed(), self.output.pieces(), queued);
        let Some(limit) = server.settings.output_buffer_limit() else {
            self.over_soft_since = None;
            return Ok(None);
        };
        if limit.hard != 0 && queued >= limit.hard {
            return Err(End::OverLimit(queued));
        }
        if limit.soft == 0 || queued < limit.soft {
            self.over_soft_since = None;
            return Ok(None);
        }
        let since = *self.over_soft_since.get_or_insert_with(Instant::now);
        let deadline = since + Duration::from_secs(limit.soft_seconds.into());
        if Instant::now() >= deadline {
            return Err(End::OverLimit(queued));
        }
        Ok(Some(deadline))
    }
}

/// How much a connection has done since it last waited for its socket, and when that's enough
/// for it to let the others go first.
///
/// A connection that waits gives up its thread, and most do after every command. One that's
/// moving a large value or working through a long pipeline doesn't: there's always more to
/// read, or room to write. Left alone it would run until the runtime's own budget stopped it,
/// tens of megabytes later, and the runtime would then poll it again straight away. And a
/// thread that's running a task isn't looking at its sockets, so a `PING` that arrives on
/// another connection meanwhile isn't even noticed.
///
/// So such a connection yields, the way that sends the thread to look for other work and for
/// input before it comes back: after every so many bytes read and written, and every so many
/// commands run. The counts start again whenever it does have to wait, so a connection that
/// takes turns anyway is never made to.
#[derive(Debug)]
struct Pace {
    bytes: usize,
    commands: usize,
    after_bytes: usize,
    after_commands: usize,
}

impl Pace {
    fn new(tuning: &Tuning) -> Pace {
        Pace {
            bytes: 0,
            commands: 0,
            after_bytes: tuning.yield_after_bytes,
            after_commands: tuning.yield_after_commands,
        }
    }

    /// Counts bytes read from the socket or written to it.
    fn moved(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// Counts a command run.
    fn ran_command(&mut self) {
        self.commands += 1;
    }

    /// Lets the others go first, if this connection has done enough since it last waited.
    async fn give_way(&mut self) {
        if self.bytes >= self.after_bytes || self.commands >= self.after_commands {
            self.rested();
            tokio::task::yield_now().await;
        }
    }

    /// Runs `wait`, which is the connection waiting for its socket, and starts the counts
    /// again if it has to wait.
    async fn through<T>(&mut self, wait: impl Future<Output = T>) -> T {
        tokio::pin!(wait);
        std::future::poll_fn(|cx| {
            let poll = wait.as_mut().poll(cx);
            // When it's the runtime's budget that has run out, nothing was waited for: the
            // task is polled again at once, with no other task or socket looked at first.
            if poll.is_pending() && has_budget_remaining() {
                self.rested();
            }
            poll
        })
        .await
    }

    fn rested(&mut self) {
        self.bytes = 0;
        self.commands = 0;
    }
}

/// When the connection will have sat idle for longer than `timeout` allows, if it neither
/// sends nor is sent anything before then. `None` if there's no timeout.
fn idle_deadline(server: &Shared, entry: &ClientEntry) -> Option<Instant> {
    server.settings.timeout().map(|timeout| {
        let last_active = Duration::from_millis(entry.last_active_ms());
        Instant::from_std(server.started + last_active + timeout)
    })
}

/// Resolves at `deadline`, or never if there's none.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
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
