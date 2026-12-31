# llm-router

> **Русская версия:** [README_ru.md](README_ru.md)

**A single `node` binary that turns a remote Ollama into a "local" one and
expands it into a self-organizing cluster of user machines.**

![Language](https://img.shields.io/badge/Go-1.27.1-00ADD8?logo=go&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-6f42c1.svg)
![Status](https://img.shields.io/badge/status-active-brightgreen)

```mermaid
flowchart LR
    C["Client<br/>any PC"]
    I["ingress<br/>no GPU · one stream per request"]
    E["egress<br/>powerful GPU machine"]
    O["Ollama :11434"]
    C -->|"HTTP :11434"| I
    I ==>|"QUIC + mTLS + FlatBuffers"| E
    E -->|"HTTP"| O
```

## TL;DR

`llm-router` is a single Go binary that turns a **remote Ollama into a
"local" one** (the client only knows `http://localhost:11434`) and scales it
into a **self-organizing cluster** of user machines. Transport is QUIC +
mTLS + FlatBuffers; routing is by model name and live node load.

## Features

- **Tunnel** — HTTP → QUIC → HTTP, mTLS, FlatBuffers; bodies stream instead of being fully buffered; WebSocket upgrade (best-effort).
- **Cluster** — self-discovery (mDNS/DNS-SD + UDP broadcast), state sync over QUIC, per-request routing (`model_routing` → load → free VRAM → RTT), LWW settings replication (HLC), `/api/tags` aggregation, twin-node detection, `user_occupied` detection.
- **Gateway** — Ollama requests are translated into an OpenAI-compatible provider (`/api/generate`, `/api/chat`; SSE/JSON → Ollama-NDJSON).
- **Telemetry** — Prometheus `/metrics`, web console `:8081` (Basic Auth), GPU/VRAM (AMD sysfs, NVIDIA NVML behind the `nvml` tag, Apple Metal), RAM/swap/load.
- **Graceful shutdown** — signal → ordered teardown (metrics → console → cluster loops → store/WAL).

## Quick start (dev)

One binary — both roles; port `:11434` on the machine **must be free** (it is best to remap the local Ollama/LMStudio, e.g. `OLLAMA_HOST=127.0.0.1:11435 ollama serve`).

```bash
# 0. Build (or go run)
go build -o bin/node ./cmd/node

# 1. Dev certificates (writes certs/ — copy the whole folder between machines)
go run ./cmd/node -gen-certs

# 2. GPU machine (egress): Ollama remapped to :11435
OLLAMA_HOST=127.0.0.1:11435 ollama serve &
./bin/node -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 \
  -server-cert certs/server.crt -server-key certs/server.key \
  -ca certs/ca.crt -server-name egress

# 3. Client machine (ingress): opens :11434, dials the GPU machine
./bin/node -no-egress -http :11434 -egress <IP-EGRESS>:4433 \
  -client-cert certs/client.crt -client-key certs/client.key \
  -ca certs/ca.crt -server-name egress

# 4. Use it as a local Ollama
curl http://127.0.0.1:11434/api/tags
ollama run llama3.2 "hello"   # a regular client works too
```

Both roles in one process (when Ollama is remapped off `:11434`): just `./bin/node`.

## Build & distributions

```bash
make build          # bin/node — cgo-free, version via ldflags
make build-nvml     # bin/node-nvml (-tags nvml, cgo) — Linux host only
make build-apple    # bin/node-apple (Metal/IORegistry, cgo) — macOS host only
make dist           # .deb (Linux) + zip (darwin/windows) in dist/
make check          # full quality gate (fmt + vet + test + lint + licenses)
```

GPU backends (NVML, Apple Metal) require cgo and cannot be cross-compiled; the default build is cgo-free and cross-compiles 6 binaries (linux/darwin/windows × amd64/arm64).

## Tech stack

Go 1.27, quic-go v0.62, FlatBuffers, Prometheus client, modernc.org/sqlite (cgo-free), grandcat/zeroconf, gopsutil, testify. No CI — the quality gate is local (`make check`).

## License

[MIT](LICENSE)
