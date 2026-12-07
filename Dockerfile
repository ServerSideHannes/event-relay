FROM rust:1.99-bookworm AS build
WORKDIR /build
RUN curl --fail --silent --show-error --location \
    https://cdn.jsdelivr.net/npm/@jitsu/js@1.11.0/dist/web/p.js.txt -o /build/p.js \
    && echo '33670bcad77d418de3f6d702e0d0f4e85a5c2cf0cfe0200347e9385d51ac8eb3  /build/p.js' | sha256sum -c
COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/target/release/event-relay /usr/local/bin/
COPY --from=build /build/p.js /usr/share/event-relay/p.js
COPY LICENSE /usr/share/event-relay/LICENSE
COPY licenses/ /usr/share/event-relay/licenses/
ENV ANALYTICS_BIND=0.0.0.0:3049 ANALYTICS_SDK_FILE=/usr/share/event-relay/p.js
USER 65532:65532
EXPOSE 3049
ENTRYPOINT ["/usr/local/bin/event-relay"]
