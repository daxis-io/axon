# The coordinator image (the hosted shape's CoordinatorContainer). Build with dist-exec as the
# Docker context: docker build -f crates/front-door/Dockerfile . (NOT built in this PR: no
# container runtime is used; the image build is documented in crates/front-door/README.md).
# Base images are pinned by digest (rust:1.95-bookworm and debian:bookworm-slim index digests,
# looked up 2026-12-06). No secret is baked in: COORDINATOR_SECRET, LEAF_SHARED_SECRET and the
# store credentials reach the container from Worker secrets when it starts.
FROM rust:1.95-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p axon-front-door
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd -r -u 10002 coordinator
COPY --from=build /src/target/release/axon-front-door /usr/local/bin/
COPY crates/front-door/config/pricing.json crates/front-door/config/spend-guard.hosted.json /etc/axon/
ENV LISTEN_ADDR=0.0.0.0:8090 PRICING_CONFIG=/etc/axon/pricing.json SPEND_GUARD_CONFIG=/etc/axon/spend-guard.hosted.json
USER coordinator
EXPOSE 8090
ENTRYPOINT ["axon-front-door", "serve"]
