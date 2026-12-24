# Build context: ./backend  (docker build -f cmd/orchestration/Dockerfile ./backend)
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/orchestration

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/service /service
EXPOSE 8081 9000
HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=6 CMD ["/service","healthcheck"]
ENTRYPOINT ["/service"]
