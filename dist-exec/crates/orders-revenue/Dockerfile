# The private COUNT receiver image: axon-orders-revenue in its `--authorized-handoff` mode.
# Build and verify it ONLY with crates/orders-revenue/scripts/image-gate.sh, which builds a
# git-archive of the verified commit; a manual docker build (below) does not verify its source and
# its SOURCE_COMMIT label proves nothing. Unverified manual build, dist-exec as the context (linux/amd64):
#   docker buildx build --platform linux/amd64 --build-arg SOURCE_COMMIT=<40-hex sha> \
#     -f crates/orders-revenue/Dockerfile .
# crates/orders-revenue/scripts/image-gate.sh builds and smoke-tests it without publishing.
# Base images are pinned by digest, the same pins as the native-executor and front-door images
# (tests/image_contract.rs checks this). No secret, profile or staging data is baked in: the
# trusted supervisor mounts a mode-0700 staging directory holding the mode-0600 profile at run
# time and passes the profile path and its SHA-256 as the arguments. The receiver binds IPv4
# loopback inside the container only; it refuses to start with a proxy variable set.
#
# The default ENTRYPOINT is unchanged: the receiver directly, as #277's exact start command expects.
# The opt-in startup supervisor is selected per run with `--entrypoint
# /usr/local/bin/axon-count-receiver-supervisor` and runs the forwarder `axon-count-loopback` and
# the receiver from the same build. `axon-count-receiver-exec` is the fixed helper that delivers
# bytes to the supervisor's private control socket. Both are built from the same verified tree.
FROM rust:1.95-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p axon-orders-revenue -p axon-count-loopback
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG SOURCE_COMMIT
RUN test -n "$SOURCE_COMMIT" && printf '%s' "$SOURCE_COMMIT" | grep -Eq '^[0-9a-f]{40}$' \
    && apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* && useradd -r -u 10003 receiver \
    && mkdir -p /etc/axon && printf '{"image":"axon-count-receiver","source_commit":"%s","platform":"linux/amd64"}\n' "$SOURCE_COMMIT" > /etc/axon/count-receiver-build.json \
    && mkdir -p /run/axon-count-receiver && chown receiver:receiver /run/axon-count-receiver && chmod 0700 /run/axon-count-receiver
LABEL org.opencontainers.image.title="axon-count-receiver" \
      org.opencontainers.image.source="https://github.com/daxis-io/axon" \
      org.opencontainers.image.revision="$SOURCE_COMMIT"
COPY --from=build /src/target/release/axon-orders-revenue /usr/local/bin/
COPY --from=build /src/target/release/axon-count-loopback /usr/local/bin/
COPY --from=build /src/target/release/axon-count-receiver-supervisor /usr/local/bin/
COPY --from=build /src/target/release/axon-count-receiver-exec /usr/local/bin/
USER receiver
# No EXPOSE and no default arguments: the profile (and its port) is supplied at run time. With no
# arguments the receiver is not in handoff mode and fails closed on empty stdin.
ENTRYPOINT ["axon-orders-revenue", "--authorized-handoff"]
