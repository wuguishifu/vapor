use std::sync::Arc;

use vapor_resp::Protocol;
use vapor_store::Memory;

use super::CommandSpec;
use crate::client::Client;
use crate::server::Shared;

/// What a handler is given besides its arguments: the connection it's running for and the
/// server it's running in.
#[derive(Debug)]
pub struct Context<'a> {
    /// The connection: its selected database, protocol, name, transaction and so on.
    pub client: &'a mut Client,
    /// What every connection shares: the settings, the memory counter, the list of clients.
    /// The store joins them once the keyspace has landed, and handlers reach it from here.
    pub server: &'a Shared,
    /// The command being run.
    pub spec: &'static CommandSpec,
}

impl Context<'_> {
    /// The protocol the reply will be written in. Few handlers need it: a [`Reply`] is the
    /// same in both, and the connection picks the form.
    ///
    /// [`Reply`]: crate::reply::Reply
    pub fn protocol(&self) -> Protocol {
        self.client.protocol()
    }

    /// The store's memory counter, which a value is built against ([`Arg::to_blob`]).
    ///
    /// [`Arg::to_blob`]: super::Arg::to_blob
    pub fn memory(&self) -> &Arc<Memory> {
        &self.server.memory
    }
}
