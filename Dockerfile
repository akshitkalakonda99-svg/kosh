# Two stages: compile with the full Go toolchain, then copy only the static
# binaries into a small runtime image.
ARG GO_IMAGE=golang:1.26-alpine
ARG RUN_IMAGE=alpine:3.22

FROM ${GO_IMAGE} AS build
WORKDIR /src
# Dependencies first: this layer is reused until go.mod or go.sum changes.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/shardd ./cmd/coordd ./cmd/kosh ./cmd/koshbench

FROM ${RUN_IMAGE}
RUN adduser -D -u 10001 kosh && mkdir /data && chown kosh /data
COPY --from=build /out/ /usr/local/bin/
USER kosh
