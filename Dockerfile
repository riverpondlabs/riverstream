# riverstream: a Kafka-compatible broker in one static binary.
#
# The broker keeps its data in /data by default, listens for Kafka clients
# on 9092 and for operations on 9100. See `riverstream help serve` for the
# flags and the environment variables.

FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /riverstream ./cmd/riverstream

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /riverstream /usr/local/bin/riverstream
VOLUME /data
EXPOSE 9092 9100
ENTRYPOINT ["riverstream"]
CMD ["serve", "-storage", "sqlite:/data/riverstream.db", "-addr", "0.0.0.0:9092", "-admin-addr", "0.0.0.0:9100"]
