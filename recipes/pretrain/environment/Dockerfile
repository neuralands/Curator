ARG CURATOR_REVISION
ARG RUNTIME_PROFILE=cuda13
ARG PYTHON_IMAGE=python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
ARG DEBIAN_SUITE=bookworm
ARG DEBIAN_MIRROR=https://snapshot.debian.org/archive/debian/20261203T000000Z
ARG DEBIAN_SECURITY_MIRROR=https://snapshot.debian.org/archive/debian-security/20261203T000000Z
ARG PYPI_ARTIFACT_BASE=https://files.pythonhosted.org/packages
ARG BUILD_TRANSPORT=upstream
ARG PREFETCH_BINARY_WHEELS=0
FROM ${PYTHON_IMAGE} AS builder
ARG http_proxy
ARG https_proxy
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ARG PYTHON_IMAGE
ARG DEBIAN_SUITE
ARG DEBIAN_MIRROR
ARG DEBIAN_SECURITY_MIRROR
ARG PYPI_ARTIFACT_BASE
ARG BUILD_TRANSPORT
ARG PREFETCH_BINARY_WHEELS
ENV DEBIAN_FRONTEND=noninteractive \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_CACHE_DIR=/opt/build-cache/uv UV_LINK_MODE=copy \
    UV_NO_SOURCES_PACKAGE=torch NO_VCS_VERSION=1 SOURCE_DATE_EPOCH=946684800 \
    CARGO_HOME=/opt/build-cache/cargo-home \
    CARGO_TARGET_DIR=/opt/build-cache/cargo CARGO_BUILD_JOBS=2 \
    CURATOR_BUILD_BASE_IMAGE=$PYTHON_IMAGE CURATOR_BUILD_DEBIAN_SUITE=$DEBIAN_SUITE CURATOR_BUILD_TRANSPORT=$BUILD_TRANSPORT \
    CURATOR_BUILD_PREFETCH_BINARY_WHEELS=$PREFETCH_BINARY_WHEELS \
    PATH=/opt/venv/bin:$PATH
RUN . /etc/os-release && test "$VERSION_CODENAME" = "$DEBIAN_SUITE" && \
    rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] %s %s main\ndeb [check-valid-until=no] %s %s-security main\n' "$DEBIAN_MIRROR" "$DEBIAN_SUITE" "$DEBIAN_SECURITY_MIRROR" "$DEBIAN_SUITE" > /etc/apt/sources.list && \
    apt-get update --error-on=any && apt-get install -y --no-install-recommends \
    ca-certificates curl xz-utils git gcc g++ make pkg-config libmagic1 lynx libssl-dev libgomp1 patchelf && \
    rm -rf /var/lib/apt/lists/*
RUN python -m pip install --no-cache-dir \
    "uv @ ${PYPI_ARTIFACT_BASE}/c3/75/1901383808ba0d421f32060ba0e9884169b685a722e1af5d87fdd4225ba6/uv-0.13.0-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.whl#sha256=52c7da0fd9056d9551124777ec77de53f0df7017daf8f98a19e947b7837416ed"
RUN test -n "$CURATOR_REVISION" && \
    case "$RUNTIME_PROFILE" in cpu|cuda13) ;; *) exit 2;; esac && \
    git init /opt/Curator && \
    git -C /opt/Curator remote add origin https://github.com/neuralands/Curator.git && \
    (git -c http.version=HTTP/1.1 -C /opt/Curator fetch --no-tags --depth=1 origin "$CURATOR_REVISION" || \
     git -c http.version=HTTP/1.1 -C /opt/Curator fetch --no-tags --depth=1 origin "$CURATOR_REVISION") && \
    GIT_LFS_SKIP_SMUDGE=1 git -C /opt/Curator checkout --detach FETCH_HEAD && \
    test "$(git -C /opt/Curator rev-parse HEAD)" = "$CURATOR_REVISION"
WORKDIR /opt/Curator/recipes/pretrain/environment
RUN python install_runtime.py --profile "$RUNTIME_PROFILE" && \
    uv pip check && \
    python build_manifest.py --profile "$RUNTIME_PROFILE" --output /opt/curator-runtime/build.json && \
    dpkg-query -W > /opt/curator-runtime/system-packages.txt

FROM ${PYTHON_IMAGE} AS runtime
ARG http_proxy
ARG https_proxy
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ARG PYTHON_IMAGE
ARG DEBIAN_SUITE
ARG DEBIAN_MIRROR
ARG DEBIAN_SECURITY_MIRROR
ARG BUILD_TRANSPORT
ENV DEBIAN_FRONTEND=noninteractive NO_VCS_VERSION=1 PYTHONNOUSERSITE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_LINK_MODE=copy UV_NO_SOURCES_PACKAGE=torch \
    CURATOR_BUILD_BASE_IMAGE=$PYTHON_IMAGE CURATOR_BUILD_DEBIAN_SUITE=$DEBIAN_SUITE CURATOR_BUILD_TRANSPORT=$BUILD_TRANSPORT \
    PATH=/opt/venv/bin:$PATH \
    NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES=compute,utility
RUN . /etc/os-release && test "$VERSION_CODENAME" = "$DEBIAN_SUITE" && \
    rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] %s %s main\ndeb [check-valid-until=no] %s %s-security main\n' "$DEBIAN_MIRROR" "$DEBIAN_SUITE" "$DEBIAN_SECURITY_MIRROR" "$DEBIAN_SUITE" > /etc/apt/sources.list && \
    apt-get update --error-on=any && apt-get install -y --no-install-recommends ca-certificates git libmagic1 lynx libgomp1 libstdc++6 && \
    rm -rf /var/lib/apt/lists/* && \
    git config --system --add safe.directory /opt/Curator
COPY --from=builder /usr/local/bin/uv /usr/local/bin/uv
COPY --from=builder /opt/venv /opt/venv
COPY --from=builder /opt/Curator /opt/Curator
COPY --from=builder /opt/curator-runtime /opt/curator-runtime
LABEL org.opencontainers.image.source="https://github.com/neuralands/Curator" \
      org.opencontainers.image.revision="$CURATOR_REVISION" \
      com.neuralands.curator.profile="$RUNTIME_PROFILE" \
      com.neuralands.curator.artifact="runtime"
WORKDIR /opt/Curator
RUN dpkg-query -W > /opt/curator-runtime/runtime-system-packages.txt && \
    uv pip check && python -m curator_pretrain environment-report --check-dependencies
CMD ["python", "-m", "curator_pretrain", "--help"]
