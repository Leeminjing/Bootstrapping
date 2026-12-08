FROM golang:1.26.5-bookworm AS oci-runner
WORKDIR /source
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /touchstone/oci-runner ./cmd/oci-runner

FROM python:3.12-slim-bookworm
COPY --from=oci-runner /touchstone/oci-runner /touchstone/oci-runner
WORKDIR /package
COPY runner/pyproject.toml ./
COPY runner/touchstone_runner ./touchstone_runner
COPY runner/touchstone_sdk ./touchstone_sdk
RUN pip install --no-cache-dir '.[optimizer]' \
    && install -d -o 10001 -g 10001 -m 0700 /workspace
ENV HOME=/tmp
USER 10001:10001
WORKDIR /workspace
ENTRYPOINT ["touchstone-runner"]
