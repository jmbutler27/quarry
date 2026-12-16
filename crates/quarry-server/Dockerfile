# The image of quarry-server. Build it from the root of the repository:
#
#   docker build --platform linux/arm64 -f crates/quarry-server/Dockerfile -t quarry-server .

FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --locked -p quarry-server

# The base has a C library and the certificates that TLS needs, and no shell.
FROM gcr.io/distroless/cc-debian12
COPY --from=build /src/target/release/quarry-server /usr/local/bin/quarry-server
EXPOSE 8080
ENTRYPOINT [ "/usr/local/bin/quarry-server" ]
