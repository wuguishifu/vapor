use std::sync::Arc;

use vapor_resp::Protocol;
use vapor_store::{Db, Memory, Store};

use super::CommandSpec;
use crate::client::Client;
use crate::server::Shared;

/// What a handler is given besides its arguments: the connection it's running for and the
/// server it's running in.
#[derive(Debug)]
pub struct Context<'a> {
    /// The connection: its selected database, protocol, name, transaction and so on.
    pub client: &'a mut Client,
    /// What every connection shares: the settings, the store, the list of clients.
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

    /// The keyspace, for a command that reaches past the connection's database (`FLUSHALL`,
    /// `SELECT`, `WATCH`).
    ///
    /// A handler runs under the store's shared gate. It takes one [`Guard`] at a time, and
    /// while it holds one it calls nothing else that locks: see "Keyspace" in the design doc.
    ///
    /// [`Guard`]: vapor_store::Guard
    pub fn store(&self) -> &Store {
        &self.server.store
    }

    /// The database the connection has selected: `ctx.db().lock(&[key])` is how a command
    /// gets at its keys.
    pub fn db(&self) -> &Db {
        self.server.store.db(self.client.db())
    }

    /// The store's memory counter, which a value is built against ([`Arg::to_blob`]).
    ///
    /// [`Arg::to_blob`]: super::Arg::to_blob
    pub fn memory(&self) -> &Arc<Memory> {
        self.server.memory()
    }
}
