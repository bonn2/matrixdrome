FROM rust:1.100.1-slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        curl \
        cmake \
        gnupg \
        libglib2.0-dev \
        pkg-config \
    && curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key \
        | gpg --dearmor -o /usr/share/keyrings/llvm-archive-keyring.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/llvm-archive-keyring.gpg] https://apt.llvm.org/bookworm/ llvm-toolchain-bookworm-21 main" \
        > /etc/apt/sources.list.d/llvm.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends clang-21 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo/ .cargo/
COPY vendor/livekit/ vendor/livekit/
COPY src/ src/
COPY assets/ assets/

ENV CARGO_BUILD_JOBS=1 \
    CC=clang-21 \
    CXX=clang++-21

RUN cargo build --locked --release

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --uid 10001 matrixdrome

COPY --from=builder /app/target/release/matrixdrome /usr/local/bin/matrixdrome

USER matrixdrome
WORKDIR /home/matrixdrome

ENTRYPOINT ["/usr/local/bin/matrixdrome"]
