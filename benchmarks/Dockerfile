FROM golang:1.24-bookworm AS builder
WORKDIR /src
COPY . .
WORKDIR /src/benchmarks
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags="-s -w" -o /out/airmq_bench_srv ./cmd/airmq_bench_srv && \
    go build -trimpath -ldflags="-s -w" -o /out/mochi_bench_srv ./cmd/mochi_bench_srv && \
    go build -trimpath -ldflags="-s -w" -o /out/compare ./cmd/compare

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends mosquitto procps && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/ /usr/local/bin/
COPY benchmarks/run_linux.sh /usr/local/bin/run_linux.sh
RUN chmod +x /usr/local/bin/run_linux.sh
ENTRYPOINT ["/usr/local/bin/run_linux.sh"]
