ARG CURATOR_REVISION
ARG RUNTIME_PROFILE=cpu
ARG PYTHON_IMAGE=python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
ARG DEBIAN_SUITE=bookworm
FROM ${PYTHON_IMAGE} AS builder
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ARG PYTHON_IMAGE
ARG DEBIAN_SUITE
ENV DEBIAN_FRONTEND=noninteractive \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_CACHE_DIR=/opt/build-cache/uv UV_LINK_MODE=copy \
    UV_NO_SOURCES_PACKAGE=torch NO_VCS_VERSION=1 SOURCE_DATE_EPOCH=946684800 \
    CARGO_HOME=/opt/build-cache/cargo-home \
    CARGO_TARGET_DIR=/opt/build-cache/cargo CARGO_BUILD_JOBS=2 \
    CURATOR_BUILD_BASE_IMAGE=$PYTHON_IMAGE CURATOR_BUILD_DEBIAN_SUITE=$DEBIAN_SUITE \
    PATH=/opt/venv/bin:$PATH
RUN . /etc/os-release && test "$VERSION_CODENAME" = "$DEBIAN_SUITE" && \
    rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261203T000000Z %s main\ndeb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261203T000000Z %s-security main\n' "$DEBIAN_SUITE" "$DEBIAN_SUITE" > /etc/apt/sources.list && \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl xz-utils git gcc g++ make pkg-config libmagic1 lynx libssl-dev libgomp1 patchelf && \
    rm -rf /var/lib/apt/lists/*
RUN python -m pip install --no-cache-dir \
    'uv @ https://files.pythonhosted.org/packages/c3/75/1901383808ba0d421f32060ba0e9884169b685a722e1af5d87fdd4225ba6/uv-0.13.0-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.whl#sha256=52c7da0fd9056d9551124777ec77de53f0df7017daf8f98a19e947b7837416ed' && \
    curl --fail --location --retry 2 https://static.rust-lang.org/dist/rust-1.94.0-x86_64-unknown-linux-gnu.tar.xz -o /tmp/rust.tar.xz && \
    printf 'e8fa4185f3ef6ae32725ff638b1ecdbff28f5d651dc0b3111e2539350d03b15a  /tmp/rust.tar.xz\n' | sha256sum --check && \
    tar -xJf /tmp/rust.tar.xz -C /tmp && \
    /tmp/rust-1.94.0-x86_64-unknown-linux-gnu/install.sh --prefix=/usr/local \
      --components=rustc,cargo,rust-std-x86_64-unknown-linux-gnu --disable-ldconfig && \
    rm -rf /tmp/rust.tar.xz /tmp/rust-1.94.0-x86_64-unknown-linux-gnu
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
    uv pip install --no-build-isolation --reinstall /opt/curator-runtime/wheels/*.whl && \
    uv pip check && \
    python build_manifest.py --profile "$RUNTIME_PROFILE" --output /opt/curator-runtime/build.json && \
    dpkg-query -W > /opt/curator-runtime/system-packages.txt

FROM ${PYTHON_IMAGE} AS runtime
ARG CURATOR_REVISION
ARG RUNTIME_PROFILE
ARG PYTHON_IMAGE
ARG DEBIAN_SUITE
ENV DEBIAN_FRONTEND=noninteractive NO_VCS_VERSION=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv VIRTUAL_ENV=/opt/venv UV_LINK_MODE=copy UV_NO_SOURCES_PACKAGE=torch \
    CURATOR_BUILD_BASE_IMAGE=$PYTHON_IMAGE CURATOR_BUILD_DEBIAN_SUITE=$DEBIAN_SUITE \
    PATH=/opt/venv/bin:$PATH \
    NVIDIA_VISIBLE_DEVICES=all NVIDIA_DRIVER_CAPABILITIES=compute,utility
RUN . /etc/os-release && test "$VERSION_CODENAME" = "$DEBIAN_SUITE" && \
    rm -f /etc/apt/sources.list.d/debian.sources && \
    printf 'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261203T000000Z %s main\ndeb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261203T000000Z %s-security main\n' "$DEBIAN_SUITE" "$DEBIAN_SUITE" > /etc/apt/sources.list && \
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
