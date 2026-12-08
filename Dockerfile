FROM node:22-bookworm-slim AS workbench
WORKDIR /source
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM golang:1.26.5-bookworm AS compiler
ARG GOPROXY
WORKDIR /source
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY api/ ./api/
RUN CGO_ENABLED=0 go build -trimpath -o /out/ \
    ./cmd/touchstone-api ./cmd/touchstone-worker ./cmd/touchstone-migrate \
    ./cmd/bootstrapping-api ./cmd/bootstrapping-worker ./cmd/bootstrapping-migrate

FROM moby/buildkit:v0.23.2 AS buildkit

FROM debian:bookworm-slim
WORKDIR /opt/bootstrapping
COPY --from=compiler /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=compiler /out/ /usr/local/bin/
COPY --from=workbench /source/dist/ /opt/bootstrapping/web/dist/
COPY --from=buildkit /usr/bin/buildctl /usr/local/bin/buildctl
ENV HOME=/tmp
USER 10001:10001
EXPOSE 8080 9090
CMD ["touchstone-api", "--config", "/etc/bootstrapping/config.json"]
