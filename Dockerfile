# Production containers for Temporaless.
#
# Three runtime targets live in this multi-stage Dockerfile:
#
# 1. `docker build --target console .` builds the optional read-only Go console
#    (`cmd/temporaless-console`) on `gcr.io/distroless/base-nossl-debian13:nonroot`
#    (`USER 65532:65532`). Node builds its UI, Go embeds it, and the distroless
#    runtime carries the binary, CA certificates, and libffi/libgcc for
#    OpenDAL's purego binding. At start OpenDAL unpacks one native library per
#    storage service into TMPDIR and removes them once its stores are open, so
#    `/tmp` must be writable and exec-capable (an in-memory emptyDir or
#    `--tmpfs ...,exec`). `make image-check` builds, smokes, and Trivy-scans it.
#
# 2. `docker build --target temporaless .` builds the distroless Rust
#    `temporaless-server` binary (`core/rs/temporaless/src/bin/temporaless_server.rs`)
#    on `gcr.io/distroless/base-nossl-debian13:nonroot` (`USER 65532:65532`),
#    serving `/healthz`, `/readyz`, and bearer-authenticated `RecordStoreService`
#    / `RecordQueryService` protobuf endpoints over OpenDAL `fs` (until
#    `opendal` `services-s3` is enabled in `Cargo.lock`).
#
# 3. The default (target-less) `runtime` stage builds the Python SDK
#    ConnectStore example (`examples/py/production_server.py`) on
#    `python:3.14.10-slim` (trixie). Python SDK example targets intentionally
#    retain `python:3.14.10-slim` rather than `distroless/base-nossl` because
#    the CPython 3.14 interpreter, `uv`-locked virtualenv, and OpenDAL's Python
#    wheel (`libstdc++6` C++ ABI) require a full Python + Debian slim userspace.
#    For your own Python service, replace the final `CMD` with your entrypoint.

# Every base image is pinned by tag and digest here, once; update the tag and
# the digest together. IMAGE_VERSION, IMAGE_REVISION and IMAGE_CREATED set
# the OCI version, revision and created labels of all runtime stages.
ARG NODE_IMAGE="node:26.14.0-trixie-slim@sha256:0266f6c9d930c7e62881a56f737231ea23fc02b0e96703da0784a09032f71389"
ARG GO_IMAGE="golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28"
ARG RUST_IMAGE="docker.io/library/rust:1.100.1-trixie@sha256:d8efef4176c256ac3b3a94cb964ce570e37906df5a818b4e8a0993a886b5932f"
ARG DEBIAN_IMAGE="debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0"
ARG DISTROLESS_IMAGE="gcr.io/distroless/base-nossl-debian13:nonroot@sha256:4006ac92504be607b70de01d1f64f38288c69fcd8faa820f6d3aed266ea32ac5"
ARG PYTHON_IMAGE="python:3.14.10-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604"
ARG UV_IMAGE="ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f"

FROM ${UV_IMAGE} AS uv

FROM ${NODE_IMAGE} AS console-ui
# npm installs the SHA-pinned dashboard framework from its public Git host.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src/cmd/temporaless-console/ui
COPY cmd/temporaless-console/ui/package.json cmd/temporaless-console/ui/package-lock.json cmd/temporaless-console/ui/.npmrc ./
RUN npm ci
COPY cmd/temporaless-console/ui/ ./
RUN npm run build

FROM ${GO_IMAGE} AS console-build
ARG GOPROXY=https://proxy.golang.org,direct
WORKDIR /src
COPY go.mod go.sum ./
COPY core/go core/go
COPY adapters/go adapters/go
COPY third_party/opendal-go third_party/opendal-go
COPY cmd/temporaless-console cmd/temporaless-console
COPY --from=console-ui /src/cmd/temporaless-console/assets/dist cmd/temporaless-console/assets/dist
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/temporaless-console ./cmd/temporaless-console

FROM ${DEBIAN_IMAGE} AS console-runtime-libs
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libffi8 libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /rootfs/etc/ssl /rootfs/etc/temporaless-console /rootfs/tmp \
    && cp -a /etc/ssl/certs /rootfs/etc/ssl/ \
    && for lib in /usr/lib/*/libffi.so.8* /usr/lib/*/libgcc_s.so.1*; do \
        mkdir -p "/rootfs$(dirname "$lib")"; \
        cp -a "$lib" "/rootfs$lib"; \
      done \
    && chmod 1777 /rootfs/tmp

FROM ${DISTROLESS_IMAGE} AS console
ARG DISTROLESS_IMAGE
ARG IMAGE_CREATED="1970-01-01T00:00:00Z"
ARG IMAGE_REVISION="unknown"
ARG IMAGE_VERSION="unknown"
LABEL org.opencontainers.image.base.name="${DISTROLESS_IMAGE}" \
      org.opencontainers.image.created="${IMAGE_CREATED}" \
      org.opencontainers.image.description="Temporaless read-only console" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${IMAGE_REVISION}" \
      org.opencontainers.image.source="https://github.com/jim-technologies/temporaless" \
      org.opencontainers.image.title="temporaless-console" \
      org.opencontainers.image.version="${IMAGE_VERSION}"
COPY --from=console-runtime-libs /rootfs/ /
# Root-owned and 0555 whatever the build host's umask: uid 65532 executes the
# binary and cannot modify it.
COPY --chmod=0555 --from=console-build /out/temporaless-console /usr/local/bin/temporaless-console
USER 65532:65532
EXPOSE 8080
# Probes: GET /healthz and GET /readyz.
ENTRYPOINT ["/usr/local/bin/temporaless-console", "-config", "/etc/temporaless-console/console.yaml"]

FROM ${RUST_IMAGE} AS rust-build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY api api
COPY core/rs core/rs
RUN cargo build --release --locked --bin temporaless-server \
    && strip target/release/temporaless-server \
    && test -x target/release/temporaless-server

FROM ${DEBIAN_IMAGE} AS rust-runtime-libs
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /rootfs/etc/ssl /rootfs/tmp \
    && cp -a /etc/ssl/certs /rootfs/etc/ssl/ \
    && for lib in /usr/lib/*/libgcc_s.so.1*; do \
        mkdir -p "/rootfs$(dirname "$lib")"; \
        cp -a "$lib" "/rootfs$lib"; \
      done \
    && chmod 1777 /rootfs/tmp

FROM ${DISTROLESS_IMAGE} AS temporaless
ARG DISTROLESS_IMAGE
ARG IMAGE_CREATED="1970-01-01T00:00:00Z"
ARG IMAGE_REVISION="unknown"
ARG IMAGE_VERSION="unknown"
LABEL org.opencontainers.image.base.name="${DISTROLESS_IMAGE}" \
      org.opencontainers.image.created="${IMAGE_CREATED}" \
      org.opencontainers.image.description="Temporaless Rust RecordStoreService server" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${IMAGE_REVISION}" \
      org.opencontainers.image.source="https://github.com/jim-technologies/temporaless" \
      org.opencontainers.image.title="temporaless-server" \
      org.opencontainers.image.version="${IMAGE_VERSION}"
COPY --from=rust-runtime-libs /rootfs/ /
COPY --chmod=0555 --from=rust-build /src/target/release/temporaless-server /usr/local/bin/temporaless-server
USER 65532:65532
EXPOSE 8080
# Probes: GET /healthz and GET /readyz. Fail-closed until AUTH_TOKEN and
# TEMPORALESS_STORAGE_SCHEME=fs (+ TEMPORALESS_ALLOW_UNSAFE_FS=1) are set.
ENTRYPOINT ["/usr/local/bin/temporaless-server"]

# Python SDK example server (requires CPython 3.14 + uv venv + libstdc++6;
# cannot run on distroless/base-nossl).
FROM ${PYTHON_IMAGE} AS builder
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never
COPY --from=uv /uv /uvx /usr/local/bin/

# System deps OpenDAL's Python binding needs at runtime.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY core/py /app/core/py
COPY README.md /app/README.md
# The library exposes ASGI and leaves the server optional. The image selects
# the lockfile-backed `server` extra so every runtime dependency is resolved
# during the repository lock update, not during the container build.
RUN cd core/py && uv sync --frozen --no-dev --extra server

FROM ${PYTHON_IMAGE} AS runtime
ARG PYTHON_IMAGE
ARG IMAGE_CREATED="1970-01-01T00:00:00Z"
ARG IMAGE_REVISION="unknown"
ARG IMAGE_VERSION="unknown"
LABEL org.opencontainers.image.base.name="${PYTHON_IMAGE}" \
      org.opencontainers.image.created="${IMAGE_CREATED}" \
      org.opencontainers.image.description="Temporaless ConnectStore example server" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.revision="${IMAGE_REVISION}" \
      org.opencontainers.image.source="https://github.com/jim-technologies/temporaless" \
      org.opencontainers.image.title="temporaless" \
      org.opencontainers.image.version="${IMAGE_VERSION}"
ENV PATH="/app/core/py/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
# Apply the current Debian fixes to packages inherited from the pinned base.
# The builder prepares the locked venv. The runtime needs no system installer.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade libssl3t64 libzstd1 openssl openssl-provider-legacy \
    && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && python -m pip --disable-pip-version-check uninstall --yes pip \
    && python -c 'import ensurepip, pathlib, shutil; shutil.rmtree(pathlib.Path(ensurepip.__file__).parent)' \
    && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
# Application code and the virtual environment stay root-owned and read-only
# to the unprivileged runtime user. Writable state belongs on an explicit
# volume/tmpfs or in the configured object-storage backend.
COPY --from=builder /app /app
COPY examples/py /app/examples/py
# Numeric, so a pod's runAsNonRoot admits the image without a runAsUser; the
# useradd above keeps uid 10001 named in /etc/passwd.
USER 10001:10001
WORKDIR /app

EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request, sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/readyz', timeout=2).status == 200 else 1)"

# Replace this CMD with your own server entrypoint. The default points at the
# canonical production_server.py wiring (auth + health + JSON logs + graceful
# shutdown). It deliberately has no credential or storage defaults and fails
# closed until AUTH_TOKEN and TEMPORALESS_STORAGE_SCHEME are configured.
CMD ["python", "examples/py/production_server.py"]
