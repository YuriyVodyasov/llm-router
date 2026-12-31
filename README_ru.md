# llm-router

> **English version:** [README.md](README.md)

**Единый бинарник `node`, который превращает удалённую Ollama в «местную» и
расширяет её до самоорганизующегося кластера из пользовательских машин.**

![Language](https://img.shields.io/badge/Go-1.27.1-00ADD8?logo=go&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-6f42c1.svg)
![Status](https://img.shields.io/badge/status-active-brightgreen)

```mermaid
flowchart LR
    C["Client<br/>любой ПК"]
    I["ingress<br/>без GPU · потоки на запрос"]
    E["egress<br/>мощная GPU-машина"]
    O["Ollama :11434"]
    C -->|"HTTP :11434"| I
    I ==>|"QUIC + mTLS + FlatBuffers"| E
    E -->|"HTTP"| O
```

## Коротко

`llm-router` — один Go-бинарник, который превращает **удалённую Ollama в
«местную»** (клиент знает только `http://localhost:11434`) и масштабирует её до
**самоорганизующегося кластера** пользовательских машин. Транспорт — QUIC +
mTLS + FlatBuffers; роутинг — по имени модели и живой нагрузке нод.

## Возможности

- **Туннель** — HTTP → QUIC → HTTP, mTLS, FlatBuffers; тела стримятся,
  не буферизуются целиком; WebSocket-апгрейд (best-effort).
- **Кластер** — самообнаружение (mDNS/DNS-SD + UDP-broadcast), state sync по
  QUIC, роутинг per-request (`model_routing` → load → free VRAM → RTT),
  LWW-репликация настроек (HLC), `/api/tags`-агрегация, детект twin-нод,
  `user_occupied`-детект.
- **Гейтвей** — Ollama-запросы транслируются в OpenAI-совместимый провайдер
  (`/api/generate`, `/api/chat`; SSE/JSON → Ollama-NDJSON).
- **Телеметрия** — Prometheus `/metrics`, web-консоль `:8081` (Basic Auth),
  GPU/VRAM (AMD sysfs, NVIDIA NVML за тегом `nvml`, Apple Metal), RAM/swap/load.
- **Graceful shutdown** — signal → упорядоченное закрытие (metrics → console →
  cluster loops → store/WAL).

## Быстрый старт (dev)

Один бинарник — обе роли; порт `:11434` на машине **должен быть свободен**
(локальную Ollama/LMStudio лучше **ремапнуть**, например
`OLLAMA_HOST=127.0.0.1:11435 ollama serve`).

```bash
# 0. Собрать (или go run)
go build -o bin/node ./cmd/node

# 1. Dev-сертификаты (пишет certs/ — скопируйте ВСЮ папку между машинами)
go run ./cmd/node -gen-certs

# 2. GPU-машина (egress): Ollama ремапнут на :11435
OLLAMA_HOST=127.0.0.1:11435 ollama serve &
./bin/node -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 \
  -server-cert certs/server.crt -server-key certs/server.key \
  -ca certs/ca.crt -server-name egress

# 3. Клиентская машина (ingress): открывает :11434, диалит GPU-машину
./bin/node -no-egress -http :11434 -egress <IP-EGRESS>:4433 \
  -client-cert certs/client.crt -client-key certs/client.key \
  -ca certs/ca.crt -server-name egress

# 4. Пользуемся как локальной Ollama
curl http://127.0.0.1:11434/api/tags
ollama run llama3.2 "привет"   # обычный клиент тоже работает
```

Обе роли в одном процессе (когда Ollama ремапнут с `:11434`): просто
`./bin/node`.

## Сборка и дистрибуции

```bash
make build          # bin/node — cgo-free, version через ldflags
make build-nvml     # bin/node-nvml (-tags nvml, cgo) — только Linux-хост
make build-apple    # bin/node-apple (Metal/IORegistry, cgo) — только macOS-хост
make dist           # .deb (Linux) + zip (darwin/windows) в dist/
make check          # полный quality gate (fmt + vet + test + lint + licenses)
```

GPU-бэкенды (NVML, Apple Metal) требуют cgo и не кросс-собираются; дефолт-сборка —
cgo-free, кросс-компиляция 6-ти бинарей (linux/darwin/windows × amd64/arm64).


## Технологии

Go 1.27, quic-go v0.62, FlatBuffers, Prometheus client, modernc.org/sqlite
(cgo-free), grandcat/zeroconf, gopsutil, testify. Без CI — quality gate
локальный (`make check`).

## Лицензия

[MIT](LICENSE)
