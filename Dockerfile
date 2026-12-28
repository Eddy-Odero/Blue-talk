FROM golang:1.24.5-alpine AS build

WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/blue-talk ./cmd/node
RUN mkdir -p /runtime-data/received && chown -R 65532:65532 /runtime-data

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/blue-talk /blue-talk
COPY --from=build --chown=65532:65532 /runtime-data /data
USER nonroot:nonroot
EXPOSE 7000/tcp
ENTRYPOINT ["/blue-talk"]
