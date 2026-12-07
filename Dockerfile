# Source: https://docs.docker.com/guides/rust/

# Pin the Rust toolchain version used in the build stage.
ARG RUST_VERSION=1.99.1

# Name of the compiled binary produced by Cargo (must match Cargo.toml package name).
ARG APP_NAME=reliquary-archiver
ARG FEATURES=pcap-parser,stream,tzsp,warps,metrics

################################################################################
# Build stage (DOI Rust image)
# This stage compiles the application.
################################################################################

FROM docker.io/library/rust:${RUST_VERSION}-alpine AS builder
ARG TARGETARCH

# Re-declare args inside the stage if you want to use them here.
ARG APP_NAME
ARG FEATURES

# All build steps happen inside /app.
WORKDIR /app

# Install build dependencies needed to compile Rust crates on Alpine
RUN apk add --no-cache clang lld musl-dev git

RUN --mount=type=bind,source=src/main.rs,target=src/main.rs \
    --mount=type=bind,source=src/lib.rs,target=src/lib.rs \
    --mount=type=bind,source=build.rs,target=build.rs \
    --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=cache,id=rqarch-cargo-$TARGETARCH,target=/app/target/ \
    --mount=type=cache,id=rqarch-cargo,target=/var/cache/cargo \
    CARGO_HOME=/var/cache/cargo cargo fetch --locked --target "$(apk --print-arch)-unknown-linux-musl"

# Build the application
RUN --mount=type=bind,source=src,target=src \
    --mount=type=bind,source=build.rs,target=build.rs \
    --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=cache,id=rqarch-cargo-$TARGETARCH,target=/app/target/ \
    --mount=type=cache,id=rqarch-cargo,target=/var/cache/cargo \
    CARGO_HOME=/var/cache/cargo cargo build --locked --release --no-default-features -F $FEATURES --target "$(apk --print-arch)-unknown-linux-musl" && \
    cp ./target/$(apk --print-arch)-unknown-linux-musl/release/$APP_NAME /bin/reliquary-archiver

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

# Drop privileges for runtime.
USER appuser

# Copy only the compiled binary from the build stage.
COPY --from=builder /bin/reliquary-archiver /bin/

# Start the application.
ENTRYPOINT [""]
CMD ["/bin/reliquary-archiver", "-s", "--tzsp-address", "0.0.0.0", "--no-export", "--log-tracking", "full"]