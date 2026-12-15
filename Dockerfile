# syntax=docker/dockerfile:1
# The chatbot bundle and the Go binaries are architecture independent to build,
# so those stages run on the builder's own platform and Go cross-compiles for
# TARGETARCH. Only the final stage runs as the target (emulated for arm64 on an
# amd64 builder), which keeps multi-platform releases fast.
FROM --platform=$BUILDPLATFORM node:22-bookworm-slim AS frontend-node
FROM --platform=$BUILDPLATFORM rust:1.98.1-bookworm AS mantis-wasm
WORKDIR /src
COPY --from=frontend-node /usr/local/bin/node /usr/local/bin/node
COPY --from=frontend-node /usr/local/lib/node_modules/npm/ /usr/local/lib/node_modules/npm/
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && rustup target add wasm32-unknown-unknown \
 && cargo install wasm-bindgen-cli --version 0.2.130 --locked
COPY sdk/rust/ sdk/rust/
COPY mantis/web/scripts/build-execution-wasm.mjs mantis/web/scripts/
RUN node mantis/web/scripts/build-execution-wasm.mjs
FROM frontend-node AS chatbot
WORKDIR /src
COPY chatbot/package.json chatbot/package-lock.json chatbot/
RUN --mount=type=cache,target=/root/.npm npm --prefix chatbot ci --include=dev --no-audit --no-fund
COPY chatbot/ chatbot/
COPY web/app/ web/app/
COPY web/favicon.svg web/favicon.svg
COPY mantis/web/src/Shell.tsx mantis/web/src/AppearanceSettings.tsx mantis/web/src/skins.ts mantis/web/src/
COPY --from=mantis-wasm /src/mantis/web/src/execution/generated/ mantis/web/src/execution/generated/
RUN npm --prefix chatbot --ignore-scripts run build && test -f web/native-chat/index.html
FROM mantis-wasm AS mantis-execution
COPY packages/mantis-sdk/ packages/mantis-sdk/
COPY mantis/web/ mantis/web/
COPY web/favicon.svg web/favicon.svg
COPY web/mantis-execution/.gitignore web/mantis-execution/.gitignore
RUN --mount=type=cache,target=/root/.npm npm --prefix packages/mantis-sdk ci --no-audit --no-fund \
 && npm --prefix packages/mantis-sdk run build \
 && npm --prefix mantis/web ci --no-audit --no-fund \
 && npm --prefix mantis/web run build:execution
FROM --platform=$BUILDPLATFORM golang:1.26.11-bookworm AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
# Empty lets build-binaries.sh size parallelism from the builder's CPUs and memory.
ARG LOOPFORGE_BUILD_JOBS=
ENV LOOPFORGE_BUILD_JOBS=${LOOPFORGE_BUILD_JOBS}
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
# Ref updates must not invalidate the Go build cache.
COPY --exclude=.git . .
# Helpers do not embed the web UI, so they compile while the chatbot stage builds.
# The runner and gate binaries are built for every OS/arch regardless; GOOS and
# GOARCH pick the architecture of the binaries that run inside this image.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build GOOS=${TARGETOS} GOARCH=${TARGETARCH} bash scripts/build-binaries.sh --helpers /out
COPY --from=chatbot /src/web/native-chat/ web/native-chat/
COPY --from=mantis-execution /src/web/execution-sdk/ web/execution-sdk/
COPY --from=mantis-execution /src/web/mantis-execution/ web/mantis-execution/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build GOOS=${TARGETOS} GOARCH=${TARGETARCH} bash scripts/build-binaries.sh --platform /out
FROM node:22-bookworm
ARG CODEBUDDY_PACKAGE=@tencent-ai/codebuddy-code@2.167.0
RUN --mount=type=cache,target=/root/.npm apt-get update && apt-get install -y --no-install-recommends ca-certificates git openssh-client bash curl python3 ripgrep \
 && rm -rf /var/lib/apt/lists/* \
 && npm install -g @openai/codex@0.162.1 @deepseek-ai/dsh@0.2.2-rc.1 @wecom/cli@1.3.4 \
 && wecom-cli --version \
 && if [ -n "$CODEBUDDY_PACKAGE" ]; then npm install -g "$CODEBUDDY_PACKAGE"; fi
# A relocatable Python that sandboxes of images without python3 mount for the
# native CLI hooks (internal/runtime/toolchain.go). Its terminfo database has
# names differing only in case, which a case-insensitive data directory (macOS)
# cannot hold; the hooks never use curses.
ARG TARGETARCH
ARG PYTHON_STANDALONE=20261110/cpython-3.12.16+20261110
ARG PYTHON_STANDALONE_SHA256_AMD64=6a9e62dad033790aef722dbd370e0ce76ce17b73627ba3ae679f537049350b39
ARG PYTHON_STANDALONE_SHA256_ARM64=b6a41defec4975d94b4ff1950236e7383e5c02ba40ea48c9ec33c66087a35aab
RUN case "${TARGETARCH:-amd64}" in \
      amd64) arch=x86_64 sum="${PYTHON_STANDALONE_SHA256_AMD64}" ;; \
      arm64) arch=aarch64 sum="${PYTHON_STANDALONE_SHA256_ARM64}" ;; \
      *) echo "unsupported arch ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/python.tar.gz "https://github.com/astral-sh/python-build-standalone/releases/download/${PYTHON_STANDALONE}-${arch}-unknown-linux-gnu-install_only_stripped.tar.gz" \
 && echo "${sum}  /tmp/python.tar.gz" | sha256sum -c - \
 && mkdir -p /app \
 && tar -xzf /tmp/python.tar.gz -C /app \
 && rm -f /tmp/python.tar.gz \
 && rm -rf /app/python/share/terminfo \
 && /app/python/bin/python3 -c 'import json,urllib.request,ctypes'
COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:27-cli /usr/local/libexec/docker/cli-plugins/docker-buildx /usr/local/libexec/docker/cli-plugins/docker-buildx
WORKDIR /app
COPY --from=build /out/ /app/bin/
COPY LICENSE LICENSE.loopforge LICENSES.md THIRD_PARTY_NOTICES.md /app/
COPY third_party/go/ /app/third_party/go/
ENV PATH="/app/bin:${PATH}"
# An explicit LOOPFORGE_COMMIT wins. Otherwise read HEAD from the build context
# so `docker build` stamps the same corner label as the release workflow.
ARG LOOPFORGE_COMMIT=
ARG LOOPFORGE_RELEASE_VERSION=
ENV LOOPFORGE_RELEASE_VERSION=${LOOPFORGE_RELEASE_VERSION}
RUN --mount=type=bind,source=.,target=/ctx,ro \
    sh /ctx/scripts/image-commit.sh /ctx /app/loopforge-commit
# The Compose upgrade checks the target image for support for migration 041.
LABEL io.loopforge.sandbox-catalog="inline"
LABEL io.mantis.execution-mysql="release-v1"
EXPOSE 8080
ENTRYPOINT ["/app/bin/agentflow"]
