//! Helpers for the tests: a stand-in for the server's read loop.

use bytes::BytesMut;

use crate::{Limits, ProtocolError, RequestDecoder, RequestEvent};

/// An event as the tests compare them. `Large` holds the payload the caller took from the
/// stream after a [`RequestEvent::LargeArg`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Ev {
    Start(usize),
    Arg(Vec<u8>),
    Large(Vec<u8>),
}

/// Feeds `chunks` to a decoder one read at a time, as the server would, and returns the events
/// and the error that stopped it, if any. A large argument's payload is taken from what's left in
/// the buffer and then straight from the next chunks, as the server takes it from the socket.
pub(crate) fn drive(chunks: &[&[u8]], limits: Limits) -> (Vec<Ev>, Option<ProtocolError>) {
    let mut decoder = RequestDecoder::new(limits);
    let mut buf = BytesMut::new();
    let mut reads = chunks.iter().copied();
    let mut events = Vec::new();
    loop {
        match decoder.decode(&mut buf) {
            Err(error) => return (events, Some(error)),
            Ok(Some(RequestEvent::Start { argc })) => events.push(Ev::Start(argc)),
            Ok(Some(RequestEvent::Arg(arg))) => events.push(Ev::Arg(arg.to_vec())),
            Ok(Some(RequestEvent::LargeArg { len })) => {
                let mut need = usize::try_from(len).expect("fits in memory");
                let from_buf = need.min(buf.len());
                let mut payload = buf.split_to(from_buf).to_vec();
                need -= from_buf;
                while need > 0 {
                    let Some(read) = reads.next() else {
                        events.push(Ev::Large(payload));
                        return (events, None);
                    };
                    let take = need.min(read.len());
                    payload.extend_from_slice(&read[..take]);
                    need -= take;
                    buf.extend_from_slice(&read[take..]);
                }
                events.push(Ev::Large(payload));
            }
            Ok(None) => match reads.next() {
                Some(read) => buf.extend_from_slice(read),
                None => return (events, None),
            },
        }
    }
}

/// [`drive`] with all of `input` in one read.
pub(crate) fn drive_whole(input: &[u8], limits: Limits) -> (Vec<Ev>, Option<ProtocolError>) {
    drive(&[input], limits)
}
