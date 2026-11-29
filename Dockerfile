# riverstream: a Kafka-compatible broker in one static binary.
#
# The broker keeps its data in /data by default, listens for Kafka clients
# on 9092 and for operations on 9100. See `riverstream help serve` for the
# flags and the environment variables.

FROM golang:1.26.11-alpine AS build
ARG VERSION=0.1.0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags="-s -w -X github.com/riverpondlabs/riverstream.Version=${VERSION}" \
    -o /riverstream ./cmd/riverstream
# The image runs as the distroless nonroot user (65532), which needs a data
# directory of its own: a volume mounted over a root-owned one is not writable.
RUN mkdir -p /out/data && touch /out/data/.keep && chown -R 65532:65532 /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /riverstream /usr/local/bin/riverstream
COPY --from=build --chown=65532:65532 /out/data /data
VOLUME /data
EXPOSE 9092 9100
ENTRYPOINT ["riverstream"]
# The operations endpoint is loopback by default; expose it deliberately,
# with -admin-token set, when it is wanted from another host.
CMD ["serve", "-storage", "sqlite:/data/riverstream.db", "-addr", "0.0.0.0:9092", "-admin-addr", "127.0.0.1:9100"]
