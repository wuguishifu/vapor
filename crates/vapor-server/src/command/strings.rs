//! The string commands: `GET`, `SET` and its options, `APPEND`, `GETRANGE`, `SETRANGE`, the
//! counters and the rest of "Strings" in `docs/design.md`.
//!
//! Empty until the pull request `feat(commands): add string commands` fills it in. Each command
//! is a [`CommandSpec`] in `COMMANDS` and a handler beside it: see the example in
//! [`command`](super).

use super::CommandSpec;

pub(super) static COMMANDS: &[CommandSpec] = &[];
