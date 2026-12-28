# Build from the repo root: docker build -f forwarder/Dockerfile .
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY forwarder/main.go ./forwarder/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /forwarder ./forwarder

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /forwarder /forwarder
USER 65534
ENTRYPOINT ["/forwarder"]
