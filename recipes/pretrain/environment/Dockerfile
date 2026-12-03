ARG CURATOR_REVISION
ARG RUNTIME_PROFILE=cpu
FROM ghcr.io/astral-sh/uv:0.13.0@sha256:cdc6093146eb3ff6a40107b38f008b789e050e77ad87865e381d9917da55a168 AS uv
FROM rust:1.94.0-slim-bookworm@sha256:a86cada82e36ebd7a9bffed7548792c55a952fdb20718eea9278a936bcb76e62 AS rust
FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS builder
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ENV DEBIAN_FRONTEND=noninteractive \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_CACHE_DIR=/opt/build-cache/uv UV_LINK_MODE=copy \
    UV_NO_SOURCES_PACKAGE=torch NO_VCS_VERSION=1 SOURCE_DATE_EPOCH=946684800 \
    CARGO_HOME=/usr/local/cargo RUSTUP_HOME=/usr/local/rustup \
    CARGO_TARGET_DIR=/opt/build-cache/cargo CARGO_BUILD_JOBS=2 \
    PATH=/opt/venv/bin:/usr/local/cargo/bin:$PATH
RUN rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261203T000000Z bookworm main\ndeb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261203T000000Z bookworm-security main\n' > /etc/apt/sources.list && \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates git gcc g++ make pkg-config libmagic1 lynx libssl-dev libgomp1 patchelf && \
    rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
COPY --from=rust /usr/local/cargo /usr/local/cargo
COPY --from=rust /usr/local/rustup /usr/local/rustup
RUN test -n "$CURATOR_REVISION" && \
    case "$RUNTIME_PROFILE" in cpu|cuda13) ;; *) exit 2;; esac && \
    GIT_LFS_SKIP_SMUDGE=1 git clone --filter=blob:none --no-checkout https://github.com/neuralands/Curator.git /opt/Curator && \
    git -C /opt/Curator fetch --depth=1 origin "$CURATOR_REVISION" && \
    git -C /opt/Curator checkout --detach "$CURATOR_REVISION" && \
    test "$(git -C /opt/Curator rev-parse HEAD)" = "$CURATOR_REVISION"
WORKDIR /opt/Curator/recipes/pretrain/environment
RUN python prepare_native.py && \
    uv sync --frozen --no-default-groups --only-group build && \
    uv sync --frozen --no-default-groups --group build --group notebook --group "$RUNTIME_PROFILE" --no-build-isolation && \
    uv build --wheel --no-sources --no-build-isolation /opt/curator-pretrain-native/marin/lib/dupekit/rust --out-dir /opt/curator-runtime/wheels && \
    uv build --wheel --no-sources --no-build-isolation /opt/curator-pretrain-native/marin/lib/dupekit --out-dir /opt/curator-runtime/wheels && \
    uv pip install --no-deps --no-build-isolation --reinstall /opt/curator-runtime/wheels/*.whl && \
    uv pip check && \
    python build_manifest.py --profile "$RUNTIME_PROFILE" --output /opt/curator-runtime/build.json && \
    dpkg-query -W > /opt/curator-runtime/system-packages.txt

FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS runtime
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ENV DEBIAN_FRONTEND=noninteractive NO_VCS_VERSION=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_LINK_MODE=copy UV_NO_SOURCES_PACKAGE=torch \
    PATH=/opt/venv/bin:$PATH \
    NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES=compute,utility
RUN rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261203T000000Z bookworm main\ndeb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261203T000000Z bookworm-security main\n' > /etc/apt/sources.list && \
    apt-get update && apt-get install -y --no-install-recommends ca-certificates git libmagic1 lynx libgomp1 && \
    rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/uv /usr/local/bin/uv
COPY --from=builder /opt/venv /opt/venv
COPY --from=builder /opt/Curator /opt/Curator
COPY --from=builder /opt/curator-pretrain-native/marin /opt/curator-pretrain-native/marin
COPY --from=builder /opt/curator-runtime /opt/curator-runtime
LABEL org.opencontainers.image.source="https://github.com/neuralands/Curator" \
      org.opencontainers.image.revision="$CURATOR_REVISION" \
      com.neuralands.curator.profile="$RUNTIME_PROFILE"
WORKDIR /opt/Curator
RUN dpkg-query -W > /opt/curator-runtime/runtime-system-packages.txt && \
    uv pip check && python -m curator_pretrain environment-report --check-dependencies
CMD ["python", "-m", "curator_pretrain", "--help"]
