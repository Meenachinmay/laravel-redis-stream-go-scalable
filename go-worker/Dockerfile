FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen

# The worker: one static binary, ~10 MB image.
FROM alpine:3.22 AS worker
COPY --from=build /out/worker /usr/local/bin/worker
USER nobody
ENTRYPOINT ["worker"]

# The HTTP load generator (docker compose run --rm loadgen ...).
FROM alpine:3.22 AS loadgen
COPY --from=build /out/loadgen /usr/local/bin/loadgen
USER nobody
ENTRYPOINT ["loadgen"]
