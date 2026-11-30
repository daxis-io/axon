# Build with dist-exec as the Docker context.
FROM rust:1.95-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p axon-native-executor
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd -r -u 10001 executor
COPY --from=build /src/target/release/axon-native-executor /usr/local/bin/
USER executor
EXPOSE 8080
ENTRYPOINT ["axon-native-executor"]
