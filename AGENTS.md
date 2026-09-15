# AGENTS.md

Single binary `cmd/node`: HTTP → QUIC (FlatBuffers, mTLS) → HTTP proxy that makes a
remote Ollama look local (`http://localhost:11434`) and scales it into a self-organizing
cluster. Module path: **`github.com/YuriyVodyasov/llm-router`** (per `go.mod` /
`.golangci.yml` — the `example/` prefix left in `Makefile`/`scripts`/`packaging` is stale
and breaks version ldflags). No CI; the quality gate is local `make check`.

## Architecture

App code under `internal/` (not importable outside the module); reusable libs under `pkg/`
(only `closer`, `types`, `version`). `cmd/node` is the **hand-rolled composition root**
(ADR-001): `main` wires everything by constructor, no DI framework. Roles toggle via
flags, one binary:

- **ingress** — HTTP `:11434`, one QUIC stream per request. Cluster-router by default;
  legacy single-`-egress` mode with `-no-cluster`.
- **egress** — QUIC `:4433` (UDP), forwards to local Ollama / gateway + control streams.
- **cluster** — `-no-cluster` disables it: `discovery` (mDNS/broadcast `:44330`),
  `membership` (peer table + state sync over QUIC), `router` (per-request target),
  `store` (SQLite identity/settings/peers, cgo-free `modernc.org/sqlite`), `hostid`
  (boot-twin + self-echo), `management` (cluster mutations), `console` (web UI `:8081`).
- **gateway** — egress mode (`-gateway`): translates Ollama → OpenAI-compatible provider.

**Wire format:** `uint32` big-endian length + FlatBuffers `Message` frame, `MaxMessageSize =
16 MiB` per frame (`internal/framing/frame.go`). Request bodies do **not** buffer end-to-end:
the head `HttpRequest` carries metadata only, the body streams as 32 KiB `StreamChunk` frames
until `is_final` — memory is O(chunk + flow control). Routing decides on a bounded 64 KiB
probe prefix; total body cap is `-max-body` (256 MiB default, 413 beyond).

`internal/cluster` = Node aggregate + `plane`/`rotation`/`telemetry`/`eventlog` sub-components.
DDD/clean-arch (deps point inward), SOLID, 12-factor, KISS/YAGNI/DRY. `ingress`/`egress`
predate this — **don't restructure them in unrelated changes.**

## Commands

```bash
make help            # self-documenting target list
make check           # GATE: fmt-verify + vet + test + lint (both tag variants) + lint-vet + licenses
make build           # bin/node — cgo-free, version via ldflags
make build-nvml      # bin/node-nvml — NVIDIA NVML (-tags nvml, cgo, Linux host only)
make build-apple     # bin/node-apple — Metal/IORegistry (cgo, macOS host only)
make gen             # flatc --go -o internal/gen schema/tunnel.fbs (flatc 2.0.8)
make certs           # go run ./cmd/node -gen-certs → writes certs/ (dev CA + server + client)
make tidy            # go mod tidy — the ONLY sanctioned way to touch go.mod/go.sum
make licenses        # regenerate THIRD_PARTY_LICENSES (scripts/licenses.sh)
make licenses-check  # go-licenses; --ignore modernc.org/mathutil (BSD-3 verified by hand)
make licenses-verify # fail if THIRD_PARTY_LICENSES is stale
make run             # both roles (ARGS="--flag" passes flags; :11434 must be free)
make run-ingress     # -no-egress -metrics :9090      ; make run-egress: -no-ingress -metrics :9091
```

`lint` runs golangci-lint twice: `./...` then `--build-tags nvml ./internal/gpuinfo/ ./cmd/node/`.
Manual run after `make certs`:
```bash
go run ./cmd/node -no-ingress -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11434 -server-cert certs/server.crt -server-key certs/server.key -ca certs/ca.crt
go run ./cmd/node -no-egress -http :11434 -egress <egress-ip>:4433 -client-cert certs/client.crt -client-key certs/client.key -ca certs/ca.crt -server-name egress
```

## Quality gate (run before every commit; `make check` = all of it)

1. Tests covering new/changed code (table-driven + `testify`).
2. `go build ./... && go vet ./... && go test ./...` (`-count=1`, race where feasible).
3. `golangci-lint run ./...` — whole repo at **0 issues**, incl. **gosec** (findings block commit).
4. `make lint-vet` — `tools/noconcat` (noconcat + preallocate) via `go vet -vettool`.
5. `make licenses-check` + `make licenses-verify`.
6. Commit (Conventional Commits with scope: `feat(cluster):`, `fix(ingress):`, `perf:`, …).
   One coherent change per commit.

## Config

- **Flags + env only; no config-file loader.** Precedence: `defaults < env < flags`.
  `flag.Parse()` is the single owner (in `cmd/node`). Unknown flags fail fast.
- Secrets never in argv/logs: prefer `*_FILE` or `*_ENV` (e.g. `-console-password-file`,
  `-gateway-api-key-file`, env `CONSOLE_PASSWORD`/`GATEWAY_API_KEY`).
- **Server timeouts:** set `ReadHeaderTimeout` + `IdleTimeout` everywhere. On the streaming
  **ingress** HTTP server `WriteTimeout` is **intentionally 0** (responses stream forever) —
  do not "fix" it. (Console also sets `IdleTimeout`.)

## Gotchas

- **`go.mod`/`go.sum` are read-only** — fix deps with `make tidy`, never by hand.
- `internal/gen/**` is **generated** (FlatBuffers) — never hand-edit; `make gen` after `schema/tunnel.fbs` changes.
- `gpuinfo` NVML/Apple backends are **cgo + platform-gated** (`-tags nvml` linux-only;
  Metal darwin-only); default builds are **cgo-free**.
- Ingress **requires `-server-name egress`** (SNI must match the server cert CN/DNS; dev
  certs include `egress`+`localhost`).
- mTLS uses **two cert pairs**: `-server-cert/-server-key` (egress) and
  `-client-cert/-client-key` (ingress); both sides share one CA. `make certs` regenerates
  `certs/` (gitignored) — copy the whole dir between machines.
- Local Ollama on `:11434` conflicts with the node: remap it (`OLLAMA_HOST=127.0.0.1:11435
  ollama serve`) and point `-ollama` at it so the node owns `:11434`.
- **`store.Open` runs idempotent schema migrations on startup** (`migrateSettingsWriter`,
  `migrateIdentityFingerprint`) — there is no separate migrate process.
- `quicx.QuicConfig`: `Allow0RTT` is **server-side only** (`-allow-0rtt`, default on; early
  data is replayable), 5 min idle, 30 s keepalive.
- **Benign UDP warning:** quic-go logs `failed to sufficiently increase receive buffer size …`
  once at startup (kernel caps the socket at `net.core.rmem_max` ≈208 KiB < 7 MiB). Not an
  app fault — do **not** suppress it.
- Secrets/key material never reach argv or logs (gosec).

## Testing

- Table-driven + `testify`; tests are **white-box co-located** `*_test.go` (same package).
  There is **no** `internal/domain`/`infrastructure`/`sqlmock`/`mocks_test.go` layering.
- Inject transient readers via **package-level seam vars** (e.g. `telemetry.readSysinfo/
  readGPU/readPS/readLlmStat`, `llmstat.runProbe`), overridden in `_test.go`.
- Multi-node tests live in `internal/integration` (real in-process clusters).
- **Keep-last-good on transient read failure** (regression-test it); never store a zero on
  an error path. `llmstat.Snapshot`'s zero value is the deliberate "no signal" sentinel.

## Lifecycle (graceful shutdown)

- Root ctx: `signal.NotifyContext(SIGINT, SIGTERM)` in `cmd/node`; all servers hang off it.
- **A role that returns on its own = a broken node** → orderly full shutdown (exit 1 on
  role error, 0 on clean signal).
- `pkg/closer` closes reverse-order with per-step budgets: metrics → console → cluster loops →
  store (WAL checkpoint). Transport roles drain off rootCtx *before* `CloseALL`
  (`context.WithoutCancel` + budget, map `http.ErrServerClosed` → nil): ingress =
  `http.Server.Shutdown` then drop peers; egress = `Listener.Close` **last** (quic-go tears
  down accepted conns on it — never close while streams may drain). Egress handlers run on
  `context.WithoutCancel` so in-flight streams finish.

## Diagnostics & telemetry

- `log/slog` structured only (never `log.Printf`/`log.Fatalf`); fatal startup =
  `slog.Error(...)` then `os.Exit(1)`.
- **One owner per state field** — a field that is always a constant zero is a bug. Normalize
  machine-wide numbers in `sysinfo`/`gpuinfo` (`Snapshot`); transport code must not re-derive them.
- Prometheus metrics are package globals registered once via `promauto` (`internal/metrics`).

## Design decisions (ADR, recorded in code/docs)

- **ADR-001** hand-rolled composition root, no DI (revisit only >~10 components / dep cycle).
- **ADR-002** local llama-server busy source (`internal/llmstat`): slot state via
  `/proc/<pid>/cmdline` → `/health` (`{"status":"no slot available"}` = busy); local-only,
  6th input to the occupied `MaxSource` alongside CPU/GPU/inflight/`/api/ps`/503-peak.
  Reports warm-up (`ok==false`) on no-server/probe-fail so keep-last-good holds.
- **ADR-003** gateway node: egress branch + `internal/gateway` translator emits Ollama-NDJSON
  (incl. `{"error":…}`); v1 = `/api/generate`+`/api/chat` OpenAI-compatible only; model map +
  key live **locally on the gateway node**, not the LWW table; gateway advertises its names in
  `NodeState.Models` so the router selects it.

## Workflow

- **Triage by P0–P3** (impact × blast radius, not effort). P0 bypasses the backlog — fix now.
- **~40-line small fixes** (incl. tests, no new deps, no API change) ship in the same change;
  larger gaps get a backlog entry with file/symbol + blocker. Record backlog in `TODO.md`
  (create it if absent); bug entries must state **when it manifests** + **how to reproduce**
  (else label it a hypothesis).
- **Decompose large work** into independently-shippable subtasks, one concern per commit; a
  parent is done only when every subtask passes `make check` on its own.

## Distribution & licenses

- MIT. `THIRD_PARTY_LICENSES` is regenerated by `make licenses` and committed; any dependency
  change (or `make tidy`) usually dirties it — regenerate in the same change.
  `--ignore modernc.org/mathutil` (BSD-3 clause verified by hand; the classifier misses it).
