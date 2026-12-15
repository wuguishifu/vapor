//! The key and expiry commands: `DEL`, `EXISTS`, `RENAME`, `SCAN`, `EXPIRE`, `TTL` and the rest
//! of "Keys and expiry" in `docs/design.md`.
//!
//! Empty until the pull request `feat(commands): add key and expiry commands` fills it in. Each
//! command is a [`CommandSpec`] in `COMMANDS` and a handler beside it: see the example in
//! [`command`](super).

use super::CommandSpec;

pub(super) static COMMANDS: &[CommandSpec] = &[];
