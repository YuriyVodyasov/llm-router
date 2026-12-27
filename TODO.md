# TODO

Backlog of open work. Entries are ranked P0–P3 (user-visible impact × blast radius, not
effort). P0 bypasses this backlog and is fixed immediately; everything else queues here.
Bug entries state **when it manifests** + **how to reproduce** (else the entry is a
hypothesis and is labeled as such). Large items are decomposed into independently-shippable
subtasks, each its own commit that passes `make check`.

---

## P3 — pprof diagnostics not wired in

**Status:** hypothesis / enhancement (no fault observed). Operational: a profiling gap that
can leave performance issues undiagnosed, but nothing is currently broken. Edges toward P2
*only if* it blocks diagnosing a real regression.

**Why it matters:** the project exposes Prometheus `/metrics` (steady-state) but has no
point-in-time profiling. Go's runtime already samples CPU/heap/goroutine/allocs; there is
nothing to attach them to, and block/mutex profiling is off by default — so contention and
leak questions can't be answered from a running node.

**Where the work lands (seams):**
- `cmd/node/main.go` — new `-pprof` flag (mirror `-metrics`: addr, empty disables), mount on
  a **loopback-only, auth-gated** mux like the console (`console.ValidateBind`,
  `main.go:224-235`). Do **not** mount on the ingress `:11434` mux — it is the public
  Ollama-compatible surface (`internal/ingress/server.go:315`); pprof there leaks runtime
  state outside.
- `internal/metrics/metrics.go` — model `Serve` (`metrics.go:113`) as the template for a
  context-driven, graceful-shutdown pprof server; register it in the `closer` (reverse-order,
  with a stop budget alongside `metricsStopTimeout`, `main.go:46`).
- `runtime.SetBlockProfileRate` / `runtime.SetMutexProfileFraction` — unset today, so
  `/debug/pprof/block` and `/mutex` return empty; enable them for contention analysis.
- `make` — a profile/dev build target without `-s -w` (the release `LDFLAGS`, `Makefile:15`,
  strips symbol table + DWARF, which makes pprof symbols unresolvable).

**Decompose into shippable subtasks:**
1. Add `-pprof` (loopback + auth) + a context-driven server wired into `closer`.
2. Enable `SetBlockProfileRate(1)` / `SetMutexProfileFraction(1)` (gate behind the same flag).
3. Add an unstripped profile build target to `Makefile`.

**Blocker / note:** none technical — gated to a dedicated change with full `make check`;
keep pprof off the public ingress surface and behind auth (security, like the console).

---
