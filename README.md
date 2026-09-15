# llm-router

**Единый бинарник `node`, который превращает удалённую Ollama в «местную» и
расширяет её до самоорганизующегося кластера из пользовательских машин.**

![Language](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-6f42c1.svg)
![Status](https://img.shields.io/badge/status-active-brightgreen)

```mermaid
flowchart LR
    C["Client<br/>любой ПК"]
    I["ingress<br/>без GPU · многопоточный, потоки на запрос"]
    E["egress<br/>мощная GPU-машина"]
    O["Ollama :11434"]
    C -->|"HTTP :11434"| I
    I ==>|"QUIC + mTLS + FlatBuffers"| E
    E -->|"HTTP"| O
```

## Коротко (TL;DR)

`llm-router` — один Go-бинарник, который превращает **удалённую Ollama в
«местную»** (клиент знает только `http://localhost:11434`) и масштабирует её до
**самоорганизующегося кластера** пользовательских машин. Транспорт — QUIC + mTLS +
FlatBuffers; роутинг — по имени модели и живой нагрузке нод (content-based routing
на 7-м уровне OSI).

**Что посмотреть**:
- **Транспорт без буферизации тел** — `internal/ingress`, `internal/egress`,
  `schema/tunnel.fbs`: тело идёт чанками 32 КиБ, память O(чанк + flow-control),
  а не O(body).
- **Самоорганизация кластера** — `internal/discovery` (mDNS + broadcast),
  `internal/membership` (state sync, SQLite, LWW), `internal/router`
  (per-request решение: `model_routing` → load → free VRAM → RTT-EWMA).
- **Детектор «занято» из 6 источников** — `internal/occupied` + `internal/llmstat`
  (CPU, GPU, tunnel-inflight, `/api/ps`, пик 503, слоты локального
  llama-server через `/proc/<pid>/cmdline` → `/health`).
- **Гейтвей OpenAI-совместимых провайдеров** — `internal/gateway` (перевод
  SSE/JSON → Ollama-NDJSON, чистая функция с `httptest`-покрытием).
- **Engineering maturity** — `make check` (fmt + vet + test + `golangci-lint`
  с `gosec` + собственный `noconcat`-анализатор) зелёный; решения — **ADR**
  (в комментариях кода); тесты table-driven + `testify`.

---

## О проекте

**Ollama** даёт запуск LLM локально, но GPU ограничена одной машиной.
`llm-router` решает это тремя слоями:

1. **Туннель.** HTTP-клиент (Ollama-совместимый клиент, `ollama run`, `ollama api`,
   `curl http://localhost:11434`) на машине без GPU обращается к удалённой
   GPU-машине, как к локальной Ollama. Транспорт — **QUIC (UDP, multiplexing,
   0-RTT)** поверх **mTLS**, нагрузка сериализуется в **FlatBuffers**. Для
   клиента ничего не меняется: он знает только про `http://localhost:11434`.

2. **Кластер.** Несколько таких нод **сами находят друг друга** (mDNS/DNS-SD +
   UDP-broadcast), обмениваются состоянием (ресурсы, загруженность, список
   моделей, настройки) и маршрутизируют каждый запрос к **самой подходящей**
   ноде — по загрузке CPU/GPU, свободной VRAM и измеренному RTT. Пользователь
   подключается к любой ноде (ingress), а роутер сам решает, где считать.

3. **Гейтвей.** Нода без своей модели может **перенаправить** запрос в
   OpenAI-совместимый провайдер (OpenAI и самостоятельно размещённые эндпоинты) — по правилу
   маршрутизации из общей таблицы кластера. Так кластер «знает» про модели,
   которых у него физически нет.

**Одна задача — одна строка конфигурации.** Роли включаются/выключаются флагами,
а не отдельными бинарниками: один и тот же `node` может быть одновременно
ingress и egress, участвовать в кластере или работать в чистом «туннельном»
режиме.

---

## Возможности

### Транспорт и проксирование
- **QUIC** (quic-go): один стрим на каждый HTTP-запрос, multiplexing, 0-RTT
  (опционально), idle-timeout и keepalive.
- **mTLS** с двумя парами сертификатов (сервер/клиент) и общим CA — взаимная
  аутентификация на каждом соединении.
- **FlatBuffers** + length-prefixed фрейминг (`uint32` big-endian). Заголовок
  несёт только метаданные, тело потока идёт чанками 32 КиБ до `is_final` —
  **память O(чанк + flow-control), а не O(весь body)**; длинный контекст и
  мультимодальные запросы не буферизуются целиком.
- Полная Ollama-совместимость: `/api/generate`, `/api/chat` (стриминг NDJSON и
  non-streaming), `/api/tags`, `/api/version`, `/api/ps`, `/api/pull`,
  `/api/show` и др.
- **WebSocket**-апгрейд (best-effort) — через тот же транспорт.

### Кластер
- **Автоматическое обнаружение** нод: mDNS/DNS-SD (zone L2/LAN) + UDP-broadcast
  fallback; порт по умолчанию `44330`.
- **State sync** по QUIC: полное `NodeState` (ресурсы, загрузка, модели,
  настройки) едет теми же фреймами; интервалы — sync 5 c, snapshot 30 c,
  models 15 c.
- **Роутер** — per-request решение: приоритет кластерной таблице
  `model_routing`, локальная нода — только failover. Скоринг кандидатов:
  `load → free VRAM → измеренный RTT (EWMA 1/4) → детерминизм по ID`.
- **Репликация настроек** на каждой ноде по **LWW** (version → updated_at →
  writer). Каждая нода хранит полную копию.
- **`/api/tags`** агрегируется по всему кластеру (кэш) — клиент видит все
  модели всех нод как единый реестр.
- **Детект «двойников»** (boot-twin) по отпечатку машины `internal/hostid` +
  runtime-ротация ID при коллизии.
- **`user_occupied`** — эвристика «пользователь сейчас генерирует» из 6 источников:
  CPU, GPU, tunnel-inflight, `/api/ps`, пик 503 Ollama и **слоты локального
  llama-server** (`/proc/<pid>/cmdline` → `/health`).
- **Тумблер `share`** — опционально выключить ноду из входящей кластерной
  маршрутизации (одна настройка, реплицируется).

### Телеметрия и управление
- **Экспорт метрик Prometheus** (эндпоинт `/metrics`, флаг `-metrics`).
- **Web-консоль** (`-console`, порт `:8081`): дашборд ресурсов, список моделей,
  настройки, `occupied`/`share`/`routing` — с HTTP Basic Auth и опциональным
  HTTPS.
- **GPU/VRAM-телеметрия**: AMD/iGPU (sysfs, pure-Go), NVIDIA (NVML за тегом
  `nvml`), Apple Silicon (Metal/IORegistry на darwin). Дефолт-сборка остаётся
  **cgo-free**.
- **RAM/swap/load** через gopsutil; `LoadPercent()` нормирует нагрузку по ядрам.
- **Graceful shutdown**: `signal.NotifyContext` + упорядоченное закрытие
  (metrics → console → cluster loops → store/WAL), с отдельным бюджетом на роль.

### Gateway в OpenAI-совместимых провайдерах
- Нода-гейтвей принимает Ollama-запросы и транслирует их в
  `/v1/chat/completions` у провайдера; ответ (SSE/JSON) переводится обратно в
  Ollama-NDJSON (включая `{"error":…}` обёртку при сбое). Теловый поток
  туннеля не трогается — нужен только NDJSON на выходе.

---

## Архитектура

Один бинарник `cmd/node` содержит **обе роли**; каждая выключается флагом
(`-no-ingress` / `-no-egress`). Control plane кластера выключается целиком
флагом `-no-cluster` (чистый туннель).

```mermaid
flowchart LR
    C["Client (any PC)<br/>ollama run / api<br/>:11434"]
    subgraph IN["ingress · роутер / legacy -egress"]
      I["HTTP :11434"]
    end
    subgraph EX["egress"]
      E["QUIC :4433"]
    end
    O["Ollama :11434"]
    G["gateway<br/>OpenAI"]
    CP["cluster control plane<br/>discovery · mDNS / broadcast<br/>membership · peer table + state sync · SQLite LWW<br/>router · store · console · metrics · occupied"]
    C -->|"HTTP :11434"| I
    I ==>|"QUIC + mTLS"| E
    E -->|"HTTP"| O
    E -.->|"или"| G
    CP <-->|"QUIC + mTLS"| IN
    CP <-->|"QUIC + mTLS"| EX
```

**Формат на проводе (wire format):** `uint32` big-endian длина + FlatBuffers-фрейм
`Message{payload}`. `MaxMessageSize = 16 MiB` — лимит на **один** фрейм; тело
стримится отдельными `StreamChunk` (32 КиБ), поэтому общий body не ограничен
этим лимитом. Настроить общий потолок можно флагом `-max-body` (дефолт 256 МиБ;
больше → HTTP 413).


### Кластер из нескольких нод

Каждая нода — тот же бинарник `cmd/node` (ingress-router + egress + локальная
Ollama). Клиент обращается к **любой** ноде по `:11434` — для него это выглядит
как обычная локальная Ollama. Ноды образуют mesh по `QUIC + mTLS`: один
QUIC-коннект на пару, control и data стримы едут по одной сессии и разведены
первым фреймом — `NodeState` vs `HttpRequest`.

```mermaid
flowchart TB
    Client["Client / agent<br/>ollama run · curl · /api/*"]

    subgraph CLUSTER["кластер · LAN · discovery: mDNS/DNS-SD + UDP broadcast"]
      direction LR
      subgraph A["node A · ingress-router"]
        direction TB
        Ahttp["HTTP :11434<br/>router + peer table"]
        Aq["QUIC :4433<br/>egress"]
        Aoll["Ollama :11435"]
        Ahttp --> Aq --> Aoll
      end
      subgraph B["node B · GPU host"]
        direction TB
        Bhttp["HTTP :11434"]
        Bq["QUIC :4433<br/>egress"]
        Boll["Ollama :11435<br/>GPU-модель"]
        Bhttp --> Bq --> Boll
      end
      subgraph C["node C"]
        direction TB
        Chttp["HTTP :11434"]
        Cq["QUIC :4433<br/>egress"]
        Coll["Ollama :11435"]
        Chttp --> Cq --> Coll
      end
      Aq <-->|"QUIC + mTLS"| Bq
      Bq <-->|"QUIC + mTLS"| Cq
      Aq <-->|"QUIC + mTLS"| Cq
    end

    Client -->|"HTTP :11434 (любая нода)"| Ahttp
    Ahttp -.->|"route → node B:4433"| Bq
```

**Как строится mesh.** Discovery (`internal/discovery`: mDNS/DNS-SD +
UDP-broadcast fallback) отвечает только на «кто есть» — лёгкий
`Announcement {id, quic_port, gen}`. Дальше **state sync** по QUIC
(`internal/membership`) держит **peer table**
`{id, ip:quic, models, load, rtt, last_seen}` в синхроне (полный
`NodeState`, ген-сравнение). Роутинг — per-request решение по `model_routing`
+ скорингу `load → free VRAM → RTT → детерминизм по ID`: локальная нода —
**только failover**, занятые и выключенные из `share` ноды пропускаются.
Настройки кластера реплицируются между нодами (LWW по версии). Всё это
отключается целиком флагом `-no-cluster`.

---

## Быстрый старт (dev)

Один бинарник — обе роли; порт `:11434` на машине **должен быть свободен**
(локальную Ollama/LMStudio лучше **ремапнуть**, например
`OLLAMA_HOST=127.0.0.1:11435 ollama serve`, чтобы нода сама владела `:11434`).

```bash
# 0. (опционально) собрать бинарник — иначе go run
go build -o bin/node ./cmd/node

# 1. Сгенерировать dev-сертификаты (пишет certs/ — скопируйте ВСЮ папку между
#    машинами; CA общий для обеих сторон)
go run ./cmd/node -gen-certs

# 2. GPU-машина (egress): Ollama ремапнут на :11435, нода владеет :11434
OLLAMA_HOST=127.0.0.1:11435 ollama serve &
./bin/node \
   -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 \
   -server-cert certs/server.crt -server-key certs/server.key \
   -client-cert certs/client.crt -client-key certs/client.key \
   -ca certs/ca.crt -server-name egress \
   -metrics :9091

# 3. Клиентская машина (ingress): открывает :11434, диалит GPU-машину
./bin/node -no-egress \
   -http :11434 -egress <IP-EGRESS>:4433 \
   -client-cert certs/client.crt -client-key certs/client.key \
   -ca certs/ca.crt -server-name egress \
   -metrics :9090

# 4. Пользуемся как локальной Ollama
curl http://127.0.0.1:11434/api/tags
curl http://127.0.0.1:11434/api/generate -d '{"model":"llama3.2","prompt":"hi"}'
ollama run llama3.2 "привет"   # обычный клиент тоже работает
```

**Обе роли в одном процессе** (когда Ollama ремапнут с `:11434`): просто
опустите флаги ролей — `./bin/node` поднимет ingress + egress сразу.

> **Кратко для `make`.** `make run` — обе роли в одном процессе;
> `make run-ingress` / `make run-egress` — отдельные; `ARGS="--flag"` передаёт
> дополнительные флаги.

---

## Роли

| Роль | Что слушает | Для чего | Включить/выключить |
|------|-------------|----------|--------------------|
| **ingress** | HTTP `:11434` | Входит трафик клиента; по одному QUIC-стриму на запрос. Кластерный роутер по умолчанию, легаси-режим на одного `-egress` с `-no-cluster`. | `-no-ingress` выключает |
| **egress** | QUIC `:4433` (UDP) | Принимает стримы, проксирует в локальную Ollama / гейтвей; принимает control-стримы (state sync). | `-no-egress` выключает |
| **кластер** | mDNS `:5353` + UDP `44330` + QUIC | Обнаружение, синхронизация состояния, роутинг, репликация настроек. | `-no-cluster` = чистый туннель |
| **гейтвей** | (часть egress) | Транслит Ollama → OpenAI-compatible провайдер. | `-gateway` (нужен в egress) |
| **консоль** | HTTP `:8081` | Web-дашборд и управление (только в кластерном режиме). | `-console ""` выключает |

---

## Конфигурация

Приоритет (от низшего к высшему): **defaults < file < env < flags**. Непонятные
ключи в конфиг-файле отклоняются на старте (fail fast — ловит опечатки). Секреты
**никогда** не в файле: предпочтительны `*_FILE` (или env) через секрет-менеджер.

### Флаги

| Флаг | Дефолт | Назначение |
|------|--------|------------|
| `-listen` | `0.0.0.0:4433` | QUIC-адрес слушателя (egress) |
| `-ollama` | `http://127.0.0.1:11434` | Базовый URL локальной Ollama (egress) |
| `-http` | `:11434` | HTTP-адрес слушателя (ingress) |
| `-egress` | `127.0.0.1:4433` | QUIC-адрес egress для диала (ingress, легаси-режим) |
| `-server-cert` / `-server-key` | `certs/server.{crt,key}` | Серверная пара mTLS (egress) |
| `-client-cert` / `-client-key` | `certs/client.{crt,key}` | Клиентская пара mTLS (ingress) |
| `-ca` | `certs/ca.crt` | Общий CA для верификации пиров |
| `-server-name` | `egress` | Ожидаемое имя сервера / **SNI** (должно совпадать с CN/DNS серверного серта) |
| `-max-body` | `256 MiB` | Потолок тела запроса на ingress (больше → 413) |
| `-metrics` | `:9090` | Адрес Prometheus; пусто — выключить |
| `-qlog` | `false` | Включить qlog-трейсинг QUIC |
| `-allow-0rtt` | `true` | Принимать 0-RTT early-data на egress (выключить на недоверенном сегменте — early-data воспроизводим) |
| `-no-egress` / `-no-ingress` | `false` | Отключить соответствующую роль |
| `-gen-certs` | `false` | Сгенерировать dev-mTLS-сертификаты в `./certs` и выйти |
| `-no-cluster` | `false` | Отключить control plane кластера (чистый туннель) |
| `-db` | `node.db` | Путь к SQLite кластера |
| `-discovery-port` | `44330` | UDP-порт обнаружения пиров |
| `-user-machine` | `false` | Анонсировать ноду как «пользовательскую» в `NodeState` |
| `-console` | `127.0.0.1:8081` | Адрес web-консоли (кластер; пусто — выключить) |
| `-console-user` / `-console-password-file` | `""` | HTTP Basic Auth консоли (пароль: файл первой строкой или env `CONSOLE_PASSWORD`) |
| `-console-cert` / `-console-key` | `""` | TLS для консоли (HTTPS) |
| `-log-level` | `info` | `debug` / `info` / `warn` / `error` |
| `-gateway` | `false` | Сделать egress гейтвеем в OpenAI-compatible провайдер |
| `-gateway-base-url` | `""` | URL провайдера (например `https://api.openai.com`) |
| `-gateway-models` | `""` | Карта моделей `ollama=provider` через запятую (например `gpt=gpt-4o,llama3.2:70b=llama3.1`) |
| `-gateway-api-key-file` | `""` | Файл с ключом провайдера (первая строка) или env `GATEWAY_API_KEY`; **ключ не печатается в argv/логах** |

### Примеры

**Чистый туннель, без кластера** (один egress на одной машине):

```bash
./bin/node -no-cluster -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 \
  -server-cert certs/server.crt -server-key certs/server.key -ca certs/ca.crt
./bin/node -no-cluster -no-egress -http :11434 -egress 10.0.0.5:4433 \
  -client-cert certs/client.crt -client-key certs/client.key -ca certs/ca.crt -server-name egress
```

**Кластер из двух нод** (обнаружат друг друга по LAN автоматически):

```bash
# GPU-нода
./bin/node -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 -user-machine=false \
  -server-cert certs/server.crt -server-key certs/server.key -ca certs/ca.crt -server-name egress \
  -console 0.0.0.0:8081 -console-user admin -console-password-file /run/secrets/console
# Клиент-нода (без GPU) — подключается к любой, роутер сам выберет, где считать
./bin/node -http :11434 -user-machine=true \
  -client-cert certs/client.crt -client-key certs/client.key -ca certs/ca.crt -server-name egress
```

### Сертификаты и mTLS
- **Оба конца используют один CA.** `make certs` / `-gen-certs` регенерирует
  всё в `certs/` — копируйте **всю папку** между машинами.
- **Две отдельные пары:** `-server-cert/-server-key` (egress) и
  `-client-cert/-client-key` (ingress).
- Ingress **требует** `-server-name egress` (SNI, должен совпадать с
  CN/DNS серверного серта). Dev-серты включают `egress` и `localhost`.
- Для прода: замените dev-серты на реальный PKI или краткосрочные
  SPIFFE-серты.

---

## Кластер: как это работает

### Обнаружение и синхронизация
- **Discovery** (`internal/discovery`): mDNS/DNS-SD с UDP-broadcast fallback на
  `44330`. Зона — L2/LAN; кластер живёт в одной подсети (или VPN-мосте).
- **Membership / state sync** (`internal/membership`): таблица пиров,
   `NodeState`, ген-сравнение (monotonic `generation`) и обмен состоянием по
   QUIC. Интервалы: sync 5 c, snapshot 30 c, models 15 c, peer-sync-timeout 3 c,
   конкурентность синка до 8.
- **Детект двойников** (`internal/hostid`): fingerprint машины + runtime-детект
  self-collision с ротацией ID (cooldown 10 мин) — защита от boot-twin.

### Роутинг
- Приоритет — кластерная таблица `model_routing`; локальная нода — **только
  failover**. Занятые (`user_occupied`) и выключенные из `share` ноды
  пропускаются.
- **Скоринг кандидата:** `load → free VRAM → измеренный RTT (EWMA 1/4, мс,
  собственный наблюдатель ноды за state-sync) → детерминизм по ID`. RTT не
  анонсируется; известное значение бьёт «неизмерено», load доминирует над RTT.
- **`/api/tags`** агрегируется по всему кластеру (кэш). Модель не найдена →
  ошибка в формате Ollama (не 500).
- **Failover per-request:** прерванный стрим не возобновляется (ограничение MVP).

### user_occupied
Эвристика «пользователь генерирует прямо сейчас» — `max(CPU%, GPU%,
tunnel-inflight, /api/ps, Ollama-503-пик, локальные слоты llama-server)`.
Многие источники — «keep last good»: при сбое чтения **не затирается** прошлое
хорошее значение (иначе роутер перегрузил бы ноду). Ручной тумблер в консоли
**перекрывает** авто-оценку.

### Репликация настроек
- Каждая нода хранит **полную копию** настроек кластера; мерж —
  **last-writer-wins** по `version → updated_at → writer` (детерминированный
  тайбрейк точных ничьих). Все реплики сходятся к **одинаковому** содержимому.
- **Допущение:** часы нод синхронизированы (NTP). При skew Δt нода с убежавшими
  вперёд часами выигрывает на Δt; порчи данных нет — LWW детерминирован,
  самовосстановление через следующую запись.

### Ленивый автопул (on-demand pull)
«Model not found» на обслуживающей стороне (локально или у пира через туннель) →
`/api/pull` **там же** → один повтор запроса. Single-flight на «цель+модель»,
бюджет 30 мин, `WithoutCancel`. Клиент видит успех либо исходную 404 при
неудаче пулла. Метрика `tunnel_model_autopull_total{result}`. (Прямая раздача
блобов между офлайн-нодами — будущая задача.)

---

## Web-консоль

Адрес по умолчанию `http://127.0.0.1:8081` (кластерный режим).

- Дашборд: ресурсы нод (CPU, GPU, VRAM, RAM, swap, load, inflight/queue),
  список моделей, состояние пиров, настройки кластера.
- Управление: переключатели `occupied` (manual), `share`, редактор `routing`,
  редактор settings (generic).
- **Безопасность:** bind ≠ loopback **требует** HTTP Basic Auth
  (`-console-user` + `-console-password-file`/`CONSOLE_PASSWORD`); HTTPS
  (`-console-cert`/`-console-key`) опционален и не снимает требование auth
  (TLS шифрует канал, но не стопает CSRF). POST-мутации ограничены
  `http.MaxBytesReader` (64 КиБ).

API-маршруты (для автоматизации):
`/api/state`, `/api/settings`, `/api/occupied`, `/api/share`, `/api/routing`
(POST), страницы `/` и `/routing`.

---

## Gateway-режим (OpenAI-совместимые провайдеры)

Нода без локальной копии модели может обслуживать её через внешнего провайдера.

```bash
./bin/node -listen 0.0.0.0:4433 \
  -gateway -gateway-base-url https://api.openai.com \
  -gateway-models "gpt=gpt-4o,llama3.2:70b=llama3.1" \
  -gateway-api-key-file /run/secrets/gateway-key \
  -server-cert certs/server.crt -server-key certs/server.key -ca certs/ca.crt
```

- `internal/gateway` — транспорт-независимый транслятор
   Ollama → OpenAI-compatible (`/api/generate`, `/api/chat` — стриминг и
  non-streaming; `/api/embeddings`/`/api/show` — вне v1).
- **Карта моделей** (`-gateway-models`) и **API-ключ** живут **локально** на
  гейтвей-ноде (флаги/env), **кластерная LWW-таблица не трогается**.
- Нода-гейтвей **анонсирует** свои имён моделей в `NodeState.Models`, и роутер
   выбирает её как целевую по правилу `model_routing`.
- Ошибки провайдера → `{"error":…}` NDJSON (HTTP 200, обёртка Ollama).
- **Ключ никогда не попадает в argv/логи** (gosec).

---

## Метрики

`-metrics :9090` (ingress) / `-metrics :9091` (egress) включают
`/metrics` (Prometheus). Примеры:

| Метрика | Лейблы | Описание |
|---------|--------|----------|
| `tunnel_requests_total` | role, method, code | Проксированные запросы |
| `tunnel_request_duration_seconds` | role | Гистограмма задержки |
| `tunnel_active_streams` | role | Открытые QUIC-стримы |
| `tunnel_bytes_total` | role, direction | Байты в/из |
| `tunnel_websocket_upgrades_total` | role, result | WS-апгрейды |
| `tunnel_route_decisions_total` | result | Решения роутера по исходу |
| `tunnel_peer_dials_total` | result | Попытки диала к пиру |
| `tunnel_peer_conn_drops_total` | — | Выброшенные кэшированные peer-соединения |
| `tunnel_route_peer_total` | reason | Запросы, перенаправленные к пиру |
| `tunnel_route_event_drops_total` | — | Выброшенные route-события |
| `tunnel_identity_conflicts_total` | — | Обнаруженные twin-ноды |
| `tunnel_model_autopull_total` | result | Ленивые пуллы моделей |
| `tunnel_ollama_busy_total` | — | Локальные 503 Ollama (queue full), проксированные egress |

---

## Сборка и дистрибуции

```bash
make help           # полный список целей
make check          # полный quality gate (см. «Разработка»)
make build          # bin/node — cgo-free, version через ldflags
make build-nvml     # bin/node-nvml (-tags nvml, cgo) — только Linux-хост
make build-apple    # bin/node-apple (Metal/IORegistry, cgo) — только macOS-хост
make gen            # flatc --go -o internal/gen schema/tunnel.fbs (flatc 2.0.8)
make certs          # go run ./cmd/node -gen-certs → certs/
make tidy           # go mod tidy — ЕДИНСТВЕННЫЙ способ править go.mod/go.sum
make dist           # .deb (Linux) + zip (darwin/windows) в dist/
make build-all      # 6 cgo-free бинарей (linux/darwin/windows × amd64/arm64)
```

- **cgo-free** — дефолт: кросс-компиляция 6-ти бинарей под любую ОС без нативного
  бэкенда.
- **GPU-бэкенды** (NVML, Apple Metal/IORegistry) требуют cgo и **не
  кросс-собираются** — только на родном хосте. Без бэкенда GPU-метрия = 0, но
  нода работает (CPU/tunnel busy-сигналы на месте).
- **Дистрибуции** (`make dist`): `.deb` для Linux (systemd unit, env-файл,
  hardening), zip для darwin/windows (бинар + `INSTALL.md` + `LICENSE`,
  **без сертификатов** — каждая нода генерит свой dev-CA).
- **В дистрибуции нет:** сертификатов, rpm, `.pkg`/`.msi`, Windows-службы/launchd
   (отложено).

---

## Эксплуатация в проде

- **Замените dev-серты** на реальный PKI или краткосрочные SPIFFE-серты.
- **Egress за файрволом:** наружу — только QUIC/UDP `4433` от ingress.
- **NTP обязателен** на всех нодах (LWW-репликация доверена wall-clock).
- **Настройте серверные таймауты** HTTP-серверов: `ReadTimeout`,
  `WriteTimeout`, `IdleTimeout`, `ReadHeaderTimeout` (никаких нулевых по
  умолчанию).
- **0-RTT** включён по умолчанию (доверенный LAN); на недоверенном сегменте
  `-allow-0rtt=false` (early-data воспроизводим — replayable по дизайну TLS 1.3).
- **Увеличьте UDP-буфер** (опционально, для bulk/модель-пушей):
  `sudo sysctl -w net.core.rmem_max=<bytes> net.core.rmem_default=<bytes>` или
  `CAP_NET_ADMIN` на сокет. Однострочное сообщение
   `failed to sufficiently increase receive buffer size …` на старте — **обычное**
  Linux-уведомление (kernel cap ~208 КиB vs 7 MiB quic-go), **не ошибка**;
  нода работает корректно.
- **Оптимистичный лок** на БД: `UPDATE ... WHERE version = ?`; circuit breaker
  вокруг БД; `sql.ErrNoRows` — доброжелателен (не триггерит breaker).
- **Migrations** — отдельный процесс (12-factor); приложение **не**
  мигрирует на старте. В compose/k8s — one-shot job, заточённый на completion.

---

## Разработка

Обязательный цикл (без пропусков) — `make check` запускает шаги 1–5 одним
проходом (fmt-verify → vet → test → lint → lint-vet → licenses):

1. Тесты на новый/изменённый код (table-driven + `testify`).
2. `go build ./... && go vet ./... && go test ./...` (`-count=1`, race где
   возможно).
3. `golangci-lint run ./...` (весь репозиторий должен быть **0 issues**, включая
   gosec — находки блокируют коммит).
4. `make lint-vet` — свои анализаторы `tools/noconcat` (нет
   `s += x` в цикле, нет slice-литералов, к которым потом `append`).
5. `make licenses-check` + `make licenses-verify` — классификация лицензий
   зависимостей и свежесть `THIRD_PARTY_LICENSES`.
6. Коммит (Conventional Commits с scope, см. `git log` как канонический пример).

### Тесты
- Table-driven + `testify`; по слоям: домен (VO/сущность), use case (mock
  repos в `mocks_test.go`), auth/leaf-инфра, интеграция (sqlmock, без live DB),
  мульти-нодовые в `internal/integration`.
- **Hot-path:** `strings.Builder` / `strings.Join` вместо `s += x` (O(n²));
   preallocation `make(T, 0, N)` с именованными capacity-константами.
- **Keep last good** при транзитных сбоях чтения (инжектируемый reader +
  регрессионный тест); никогда не сохранять zero на error-path.
- **Единый владелец** у каждого поля схемы/состояния; constant-zero-поле — это
  баг (подключить реальное значение или убрать).

### FlatBuffers
Схема — `schema/tunnel.fbs`. После правки — **регенерация**:

```bash
make gen    # flatc --go -o internal/gen schema/tunnel.fbs
```

Правки вручную в `internal/gen/` запрещены — это generated code.

## Структура проекта

```
cmd/node/            один бинарник: HTTP + QUIC + control plane + console + gateway
internal/            весь прикладной код (не импортируется извне модуля):
  ingress/             HTTP-вход → роутер (кластерный / легаси -egress)
  egress/              QUIC-слушатель → локальная Ollama + control-стримы
  framing/             length-prefixed фрейминг, MaxMessageSize
  mtls/                mTLS: загрузка конфигов + dev-сертификаты
  quicx/               QUIC config/dial/listen (Allow0RTT, idle/keepalive)
  logging/             slog JSON init (trace_id/user_id)
  discovery/           mDNS/DNS-SD + UDP broadcast fallback
  membership/          таблица пиров, NodeState, gen-сравнение, state sync
  router/              lookup/скоринг, /api/tags агрегация, failover
  store/               SQLite (modernc.org/sqlite, cgo-free): identity/settings/peers
  cluster/             Node-агрегат + sub-компоненты plane/rotation/telemetry
  management/          менеджер кластерных мутаций (console + LWW settings)
  console/             web UI :8081
  occupied/            эвристика user_occupied (CPU+GPU+inflight+/api/ps/503/llama-slots)
  gpuinfo/             GPU/VRAM телеметрия (AMD sysfs / NVML / Apple Metal)
  sysinfo/             RAM/swap/load1 (gopsutil), LoadPercent
  hostid/              fingerprint машины + local-IP set (boot-twin / self-echo)
  ollama/              HTTP-клиент локальной Ollama /api/tags
  llmstat/             слоты локального llama-server (P3, /proc/<pid>/cmdline → /health)
  gateway/             транслятор Ollama → OpenAI-compatible (v1)
  tunnelfb/            FlatBuffers build/parse
  gen/tunnel/          сгенерированный FlatBuffers-код (make gen)
  metrics/             Prometheus-метрики (promauto, package globals)
  integration/         мульти-нодовые интеграционные тесты
pkg/                   переиспользуемые библиотеки (пригодны для других проектов);
                       в конечном итоге всё здесь выносится в отдельные Go-модули/репозитории:
  closer/              обратный порядок закрытия, таймаут на шаг
  types/               TimeDuration (yaml/text декодинг)
  version/             build-info через ldflags (get_version.sh)
tools/noconcat/        свои анализаторы на go/analysis (noconcat + preallocate)
schema/tunnel.fbs      FlatBuffers-схема (единый источник формата на проводе)
packaging/             .deb/zip-дистрибуции (systemd unit, install.md)
```

---


## Технологии

- **Go 1.27**, [quic-go](https://github.com/quic-go/quic-go)
  ([0.62.0](https://github.com/quic-go/quic-go/releases/tag/v0.62.0)),
  [FlatBuffers](https://github.com/google/flatbuffers)
  (25.12.19), [Prometheus client](https://github.com/prometheus/client_golang)
  (1.24.1), [gopsutil v4](https://github.com/shirou/gopsutil),
  [modernc.org/sqlite](https://modernc.org/sqlite) (cgo-free),
  [grandcat/zeroconf](https://github.com/grandcat/zeroconf),
  [stretchr/testify](https://github.com/stretchr/testify) (1.12.1).
- **cgo-free** по умолчанию (NVML и Apple Metal опциональны через build-теги).
- **Без CI**: quality gate — локальный `make check`.

---

## Лицензия

[MIT](LICENSE) — см. файл `LICENSE`.
