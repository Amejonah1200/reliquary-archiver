# Adapted from the fork's Dockerfile (https://docs.docker.com/guides/rust/),
# with one change that makes multi-platform builds fast: the build stage is
# pinned to $BUILDPLATFORM, so it always runs natively on the build machine,
# and cargo-zigbuild drives zig to cross-compile for the requested target. No
# emulation is involved in compiling — the arm64 binary is produced at full
# speed on any x86_64 machine, so `docker buildx build --platform
# linux/amd64,linux/arm64` builds both at native speed. QEMU is only needed
# for the runtime stage's adduser (seconds), and for running the images
# locally.

# Pin the Rust toolchain version used in the build stage.
ARG RUST_VERSION=1.100.1

# Name of the compiled binary produced by Cargo (must match Cargo.toml package name).
ARG APP_NAME=reliquary-archiver
# The features the image's binary is built with: reading .pcap files, the
# websocket server, the HTTP API, TZSP capture, the warp database, the
# metrics endpoint and the banner art.
ARG FEATURES=pcap-parser,stream,server,tzsp,warps,metrics,art

################################################################################
# Build stage (DOI Rust image)
# This stage compiles the application.
################################################################################

FROM --platform=$BUILDPLATFORM docker.io/library/rust:${RUST_VERSION}-alpine AS builder
ARG TARGETARCH

# Re-declare args inside the stage if you want to use them here.
ARG APP_NAME
ARG FEATURES

# All build steps happen inside /app.
WORKDIR /app

# zig is the cross compiler and linker cargo-zigbuild drives; clang, lld,
# musl-dev and git are the rest of the toolchain the C dependencies (the
# bundled sqlite, ring) and the git dependency expect. The musl std libraries
# for both target architectures are installed, whichever one this stage ends
# up building. The cache dirs are pinned so zig and cargo-zigbuild find a
# writable one whatever HOME is.
ENV XDG_CACHE_HOME=/var/cache
RUN apk add --no-cache clang lld musl-dev git zig \
    && cargo install --locked cargo-zigbuild --version 0.25.1 \
    && for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl; do \
         rustup target list --installed | grep -qx "$target" || rustup target add "$target"; \
       done

# Fetch the dependencies once, for the target, so the build step starts with a
# warm registry cache. Only the manifests are mounted: fetching doesn't read
# the sources.
RUN --mount=type=bind,source=src/main.rs,target=src/main.rs \
    --mount=type=bind,source=src/lib.rs,target=src/lib.rs \
    --mount=type=bind,source=build.rs,target=build.rs \
    --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=cache,id=rqarch-cargo-$TARGETARCH,target=/app/target/ \
    --mount=type=cache,id=rqarch-cargo,target=/var/cache/cargo \
    set -eu; \
    case "$TARGETARCH" in \
        amd64) TRIPLE=x86_64-unknown-linux-musl ;; \
        arm64) TRIPLE=aarch64-unknown-linux-musl ;; \
        *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    CARGO_HOME=/var/cache/cargo cargo fetch --locked --target "$TRIPLE"

# Build the application, cross-compiled for the target by zig, and move the
# binary where the runtime stage picks it up.
RUN --mount=type=bind,source=src,target=src \
    --mount=type=bind,source=build.rs,target=build.rs \
    --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=cache,id=rqarch-cargo-$TARGETARCH,target=/app/target/ \
    --mount=type=cache,id=rqarch-cargo,target=/var/cache/cargo \
    set -eu; \
    case "$TARGETARCH" in \
        amd64) TRIPLE=x86_64-unknown-linux-musl ;; \
        arm64) TRIPLE=aarch64-unknown-linux-musl ;; \
        *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    CARGO_HOME=/var/cache/cargo cargo zigbuild --locked --release --no-default-features -F "$FEATURES" --target "$TRIPLE" && \
    cp ./target/"$TRIPLE"/release/"$APP_NAME" /bin/reliquary-archiver

################################################################################
# Runtime stage (DOI Alpine image)
# This stage runs the already-compiled binary with minimal dependencies.
################################################################################

FROM docker.io/library/alpine:3.24.4 AS final

# Create a non-privileged user (recommended best practice)
ARG UID=10001
RUN adduser \
    --disabled-password \
    --gecos "" \
    --home "/nonexistent" \
    --shell "/sbin/nologin" \
    --no-create-home \
    --uid "${UID}" \
    appuser

# The fork's image left the app without a data folder: its runtime user has no
# home, so the warp database had nowhere to live and wasn't kept. The app reads
# RELIQUARY_ARCHIVER_DATA_DIR for its --data-dir flag — point it at /data,
# owned by appuser, and keep it a volume so the history outlives the container.
RUN mkdir -p /data && chown appuser:appuser /data
ENV RELIQUARY_ARCHIVER_DATA_DIR=/data
VOLUME /data

# Drop privileges for runtime.
USER appuser

# Copy only the compiled binary from the build stage.
COPY --from=builder /bin/reliquary-archiver /bin/

# The websocket server (TCP) and the TZSP listener (UDP), at their defaults.
EXPOSE 23313/tcp 37008/udp

# No HEALTHCHECK instruction here on purpose. The app answers GET / on that
# port with a liveness JSON ({"status": "ok", version, uptime_seconds, ...}),
# and whatever runs the image can probe it from outside: k8s liveness and
# readiness probes hit it with httpGet — no in-container client involved — and
# Docker HEALTHCHECK would be ignored by k8s anyway, while needing a client
# binary (busybox wget) baked into the runtime. The check belongs to the
# orchestrator, not the image.

# Start the application.
ENTRYPOINT ["/bin/reliquary-archiver"]
CMD ["-s", "--tzsp-address", "0.0.0.0", "--no-export"]