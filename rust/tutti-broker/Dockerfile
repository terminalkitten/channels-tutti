# Built from the repository root: docker build -f rust/tutti-broker/Dockerfile .
FROM rust:1.99-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p tutti-broker --bin tutti-broker && mkdir /data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/tutti-broker /usr/local/bin/tutti-broker
# For --persist /data on a volume: a new volume takes this directory's owner.
COPY --from=build --chown=nonroot:nonroot /data /data
EXPOSE 7100
USER nonroot
ENTRYPOINT ["tutti-broker"]
# Plain TCP: the broker warns about it. Pass --tls-cert, --tls-key and --tls-client-ca
# outside a trusted network (docs/guides/security.md).
CMD ["--listen", "tcp://0.0.0.0:7100"]
