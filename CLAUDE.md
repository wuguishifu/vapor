# vapor

An in-memory key-value store that speaks the Redis protocol and stores values of any size.

`docs/design.md` is the contract: read it before changing anything. A change that alters behavior
or an interface it describes updates it in the same pull request.

## Rules

The six rules under "Rules every change keeps" in the design doc are not negotiable. In short:

1. Never hold a lock across an `await`.
2. Do nothing under a lock that scales with a value's size, freeing included.
3. Never buffer a large value whole outside the store.
4. Count memory when it's allocated and uncount it when it's freed.
5. Match Redis's replies and error strings byte for byte. When unsure, ask a real Redis.
6. No `unsafe` without a `SAFETY` comment and a reason the safe way won't do.

## Checks

Run all three before pushing. CI runs the same.

```
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

## Conventions

- Tests go with the change. Every command gets differential tests against a real Redis, error
  cases included (see "Testing" in the design doc).
- Comments say why, in plain sentences, like the ones already there.
- Dependencies are declared in the root `Cargo.toml` and used with `workspace = true`.
- Pull requests are squash-merged. The title is a conventional commit in lowercase and becomes the
  commit message. `skip-release` in the title skips that merge's release.
