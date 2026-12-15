//! The transaction commands: `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`.
//!
//! Empty until the pull request `feat(commands): add transactions` fills it in. That pull
//! request also puts queueing into dispatch, at the step marked for it in `dispatch.rs`, and
//! gives [`Transaction`](crate::client::Transaction) its behavior. Each command is a
//! [`CommandSpec`] in `COMMANDS` and a handler beside it: see the example in [`command`](super).

use super::CommandSpec;

pub(super) static COMMANDS: &[CommandSpec] = &[];
