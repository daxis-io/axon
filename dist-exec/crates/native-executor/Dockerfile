# Build with dist-exec as the Docker context. Base images are pinned by digest (multi-arch index
# digests of rust:1.95-bookworm and debian:bookworm-slim, looked up 2026-12-06); a test
# (front-door/tests/hosted_config.rs) checks the pins, the non-root user and that no secret is
# baked in. Secrets reach the container only through its Worker integration at runtime.
FROM rust:1.95-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p axon-native-executor
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd -r -u 10001 executor
COPY --from=build /src/target/release/axon-native-executor /usr/local/bin/
USER executor
EXPOSE 8080
ENTRYPOINT ["axon-native-executor"]
