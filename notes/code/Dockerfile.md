# `Dockerfile`

The recipe for the container image that all cluster nodes use.

## Lines 1–5

```dockerfile
# Two stages: compile with the full Go toolchain, then copy only the static
# binaries into a small runtime image.
ARG GO_IMAGE=golang:1.26-alpine
ARG RUN_IMAGE=alpine:3.22

```

Comments, and `ARG`: build-time variables with defaults, so the base images can be swapped (useful when a registry rate-limits).

## Lines 6–12

```dockerfile
FROM ${GO_IMAGE} AS build
WORKDIR /src
# Dependencies first: this layer is reused until go.mod or go.sum changes.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/shardd ./cmd/coordd ./cmd/kosh ./cmd/koshbench
```

Stage one, named `build`, has the Go compiler. `go.mod` and `go.sum` are copied and downloaded **first** so Docker can reuse that cached layer when only source code changes. `CGO_ENABLED=0` produces static binaries with no C library dependency; `-trimpath` removes local file paths; `-ldflags="-s -w"` strips debug symbols to shrink them. Four programs are built into `/out/`.

## Lines 13–17

```dockerfile

FROM ${RUN_IMAGE}
RUN adduser -D -u 10001 kosh && mkdir /data && chown kosh /data
COPY --from=build /out/ /usr/local/bin/
USER kosh
```

Stage two is a small image containing only the binaries: no compiler, no source. It creates an unprivileged user (uid 10001) and a `/data` directory it owns, and runs as that user instead of root. There is no `CMD`: Compose supplies the command per service.
