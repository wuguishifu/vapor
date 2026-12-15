# syntax=docker/dockerfile:1

# The one recipe for the vapor binary and its image (see "CI and releases" in docs/design.md).
#
#   docker build .                                      compile from source, then the image
#   docker build --target binary --output type=local,dest=out .
#                                                       compile, and export just the binary
#   docker build --build-arg BINARY=prebuilt .          the image, from prebuilt/linux-<arch>/vapor
#
# The release workflow compiles each architecture on its own native runner with the second form,
# then assembles the multi-architecture image from those same binaries with the third, so nothing
# is compiled twice or under emulation.

# Must match the channel in rust-toolchain.toml. The build stage checks that it does.
ARG RUST_VERSION=1.96.0
# Where the image's binary comes from: "build" compiles it, "prebuilt" takes it from the build
# context. BuildKit only runs the stages the target needs, so "prebuilt" never compiles.
ARG BINARY=build

# Rust on Alpine targets musl, which links statically by default, so the binary runs on scratch.
# The image already has gcc and musl-dev, which mimalloc needs to compile its C.
FROM rust:${RUST_VERSION}-alpine AS build
ARG RUST_VERSION
# Setting the toolchain overrides rust-toolchain.toml, which would otherwise make rustup download
# clippy and rustfmt, which a build doesn't use, every time. The check below keeps the two in step.
ENV RUSTUP_TOOLCHAIN=${RUST_VERSION} \
    CARGO_TERM_COLOR=always
WORKDIR /build
# Only what cargo reads, so a change to the docs or the workflows doesn't recompile anything.
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY crates crates
# The version the binary reports (crates/vapor-server/src/lib.rs). Declared after the copies so a
# new version doesn't invalidate them.
ARG VAPOR_VERSION
ARG TARGETARCH
# The target dir is a cache mount, not a layer, so its contents never reach an image: the binary is
# copied out of it in the same step. One per architecture, since builds for two architectures would
# otherwise keep throwing each other's artifacts away.
RUN --mount=type=cache,id=vapor-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=vapor-target-${TARGETARCH},target=/build/target,sharing=locked \
    <<'EOF'
set -eu
if ! grep -qx "channel = \"$RUST_VERSION\"" rust-toolchain.toml; then
  echo "rust-toolchain.toml doesn't pin $RUST_VERSION: update RUST_VERSION in the Dockerfile to match" >&2
  exit 1
fi
# `--build-arg VAPOR_VERSION=` (a script passing an empty variable) sets it to "", and the binary
# would report an empty version. Empty means "no version", so that build reports 0.0.0 too.
if [ -n "${VAPOR_VERSION:-}" ]; then
  export VAPOR_VERSION
else
  unset VAPOR_VERSION
fi
cargo build --release --locked -p vapor-server
mkdir /out
cp target/release/vapor /out/vapor
EOF

FROM scratch AS binary-build
COPY --from=build /out/vapor /vapor

# The release job lays out each architecture's binary as prebuilt/linux-<arch>/vapor.
FROM scratch AS binary-prebuilt
ARG TARGETARCH
COPY --chmod=0755 prebuilt/linux-${TARGETARCH}/vapor /vapor

# Holds the binary and nothing else, so `--target binary --output type=local` exports just that.
FROM binary-${BINARY} AS binary

FROM scratch
ARG VAPOR_VERSION
ARG VAPOR_REVISION
# GHCR links the package to the repository named in image.source.
LABEL org.opencontainers.image.source="https://github.com/wuguishifu/vapor" \
      org.opencontainers.image.title="vapor" \
      org.opencontainers.image.description="An in-memory key-value store that speaks the Redis protocol and stores values of any size" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${VAPOR_VERSION:-0.0.0}" \
      org.opencontainers.image.revision="${VAPOR_REVISION}"
COPY --from=binary /vapor /usr/local/bin/vapor
# vapor binds to 127.0.0.1 by default, which nothing outside the container could reach.
ENV VAPOR_BIND=0.0.0.0
# mimalloc gives freed memory back to the system only once a purge delay has passed (a second by
# default), and then only when some later allocation or free gets round to it: a server that goes
# quiet after a burst of expiring blobs would keep their memory. With no delay a freed chunk goes
# back at once. See "Giving memory back" in docs/design.md. The resident-memory test in
# crates/vapor-server/tests/it/memory.rs reads this line and runs the binary with it.
ENV MIMALLOC_PURGE_DELAY=0
EXPOSE 6379
# Not root. Numeric, because scratch has no /etc/passwd to look a name up in.
USER 65532:65532
# The image has no shell and no redis-cli, so the binary checks itself: it sends a PING to the
# server this container runs, on the port and address that server was given, by flag or by
# variable. A server that wants a password counts as healthy without the check knowing it.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --start-interval=1s --retries=3 \
    CMD ["/usr/local/bin/vapor", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/vapor"]
