FROM node:22.17.0-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends bubblewrap curl iproute2 jq python3 util-linux zstd \
    && rm -rf /var/lib/apt/lists/*
