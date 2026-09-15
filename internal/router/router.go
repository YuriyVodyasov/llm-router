// Package router decides where a client request goes: to a remote cluster
// peer over QUIC or to the local Ollama. Cluster first, local only as failover.
package router

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// errBadObjectToken aborts an object walk on a token that is neither a key
// nor the closing delimiter (malformed body).
var errBadObjectToken = errors.New("json object walk: unexpected token")

// DefaultLoadCeiling is the load_percent above which a peer counts as busy.
const DefaultLoadCeiling = 90

// Request is the routing-relevant view of a client request.
type Request struct {
	Model    string
	HasModel bool

	// NumCtx is the request's best-effort context length (top-level
	// "options.num_ctx"). Unset (HasNumCtx=false) when the client did not
	// request one or the value was not a JSON integer. Carried for future
	// VRAM-fit routing; routing today keys only on Model.
	NumCtx    int64
	HasNumCtx bool
}

// Action tells the transport what to do with the request.
type Action uint8

const (
	// ActionLocal forwards to the local Ollama.
	ActionLocal Action = iota
	// ActionRemote sends the request to a cluster peer over QUIC.
	ActionRemote
	// ActionReject answers 503 without proxying (all known peers busy).
	ActionReject
)

// String returns the stable label used in metrics and the console history.
func (a Action) String() string {
	switch a {
	case ActionLocal:
		return "local"

	case ActionRemote:
		return "remote"

	case ActionReject:
		return "reject"

	default:
		return "unknown"
	}
}

// Decision tells the transport where to send the request.
type Decision struct {
	Action   Action
	PeerID   string // set for ActionRemote
	PeerAddr string // host:port of the peer's QUIC listener for ActionRemote
	Reason   string // human-readable rationale for metrics/logs
}

// SelfView is this node's own model registry and identity.
type SelfView struct {
	ID     string
	Models []tunnelfb.ModelEntry
}

// Ollama endpoints whose JSON body carries a "model" field. Everything else
// is handled locally (documented limitation for pull/push/create/version/tags).
const (
	pathGenerate   = "/api/generate"
	pathChat       = "/api/chat"
	pathEmbeddings = "/api/embeddings"
	pathShow       = "/api/show"
)

func isRoutablePath(path string) bool {
	switch path {
	case pathGenerate, pathChat, pathEmbeddings, pathShow:
		return true

	default:
		return false
	}
}

// ScanStatus reports how much of the top-level JSON object a ProbeRequest
// prefix consumed.
type ScanStatus uint8

const (
	// ScanComplete means the top-level object was fully scanned from the
	// prefix: a missing model is authoritative, i.e. the request is
	// unroutable. Method/path shortcuts also decode as complete.
	ScanComplete ScanStatus = iota
	// ScanTruncated means the prefix ended inside the JSON. The caller may
	// buffer more bytes and re-probe: the model might still be ahead. It also
	// covers empty or malformed prefixes, which the upstream Ollama rejects
	// anyway when they cannot be resolved.
	ScanTruncated
)

// ProbeRequest extracts routing metadata from a bounded prefix of the request
// body without requiring the whole body (streaming plan, TODO.md «>16 МиБ»).
// The caller owns the buffering: read up to probeCap bytes, probe, and only
// re-probe when ScanTruncated with a longer (concatenated) prefix. The token
// walk consumes at most the prefix; memory is bounded by probeCap, not the
// body size.
func ProbeRequest(method, path string, prefix []byte) (Request, ScanStatus) {
	if method != http.MethodPost || !isRoutablePath(path) {
		var unroutable Request

		return unroutable, ScanComplete
	}

	out := probeJSON(prefix)

	var req Request
	if out.foundModel {
		req.Model = out.model
		req.HasModel = true
	}

	if out.foundNumCtx {
		req.NumCtx = out.numCtx
		req.HasNumCtx = true
	}

	status := ScanTruncated
	if out.complete {
		status = ScanComplete
	}

	return req, status
}

// scanOutcome carries what a bounded JSON-object walk captured and whether it
// ended on a clean object close.
type scanOutcome struct {
	model       string
	numCtx      int64
	foundModel  bool
	foundNumCtx bool
	complete    bool
}

// probeJSON walks the top-level object of prefix for "model" and
// "options.num_ctx" without materializing the full JSON into Go values. It
// stops at the first decode error (truncation or malformed input) or at the
// closing brace; a walk that never saw the brace reports complete=false so the
// caller knows the prefix was cut.
func probeJSON(prefix []byte) scanOutcome { //nolint:cyclop,funlen,gocognit // token-walk with two captured fields
	var out scanOutcome

	dec := json.NewDecoder(bytes.NewReader(prefix))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return out // empty prefix or malformed start
	}

	open, ok := tok.(json.Delim)
	if !ok || open != '{' {
		out.complete = true // not an object: authoritative "no model"

		return out
	}

	for {
		keyTok, keyErr := dec.Token()
		if keyErr != nil {
			return out // truncated before the object closed
		}

		if closing, isDelim := keyTok.(json.Delim); isDelim && closing == '}' {
			out.complete = true

			return out
		}

		key, isString := keyTok.(string)
		if !isString {
			return out // malformed body
		}

		switch key {
		case "model":
			val, valErr := dec.Token()
			if valErr != nil {
				return out
			}

			if s, isModel := val.(string); isModel {
				out.model = s
				out.foundModel = true
			}

		case "options":
			val, valErr := dec.Token()
			if valErr != nil {
				return out
			}

			if obj, isObj := val.(json.Delim); isObj && obj == '{' {
				optsErr := scanOptions(dec, &out)
				if optsErr != nil {
					return out
				}
			}

		default:
			skipErr := skipJSONValue(dec)
			if skipErr != nil {
				return out
			}
		}
	}
}

// scanOptions walks a top-level "options" object for num_ctx; any error
// (truncation or malformed input) bubbles up to probeJSON and flags the walk
// as incomplete.
func scanOptions(dec *json.Decoder, out *scanOutcome) error { //nolint:cyclop // walks options for num_ctx
	for {
		keyTok, keyErr := dec.Token()
		if keyErr != nil {
			return keyErr
		}

		if closing, isDelim := keyTok.(json.Delim); isDelim && closing == '}' {
			return nil
		}

		key, isString := keyTok.(string)
		if !isString {
			return errBadObjectToken
		}

		if key != "num_ctx" {
			skipErr := skipJSONValue(dec)
			if skipErr != nil {
				return skipErr
			}

			continue
		}

		val, valErr := dec.Token()
		if valErr != nil {
			return valErr
		}

		if n, isNum := val.(json.Number); isNum {
			i, iErr := n.Int64()
			if iErr == nil {
				out.numCtx = i
				out.foundNumCtx = true
			}
		}
	}
}

// ParseRequest extracts routing metadata from a fully buffered request body.
// It is the pre-streaming entry point (the transport still buffers the whole
// body today); streaming callers use ProbeRequest on a bounded prefix and
// re-probe on ScanTruncated.
func ParseRequest(method, path string, body []byte) Request {
	req, _ := ProbeRequest(method, path, body)

	return req
}

// skipJSONValue advances the decoder past one JSON value, recursively
// descending into objects and arrays so the outer loop stays in sync.
func skipJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}

	delim, ok := tok.(json.Delim)
	if !ok {
		return nil // leaf value
	}

	return skipDelimited(dec, delim)
}

// skipDelimited consumes tokens until the matching closing delimiter of open.
// Objects alternate key/value so each key is followed by a skipped value;
// array elements are walked by their own container where nested, because a
// linear scan cannot tell an inner close from ours.
func skipDelimited(dec *json.Decoder, open json.Delim) error {
	closing := opposite(open)

	for {
		tok, tokErr := dec.Token()
		if tokErr != nil {
			return tokErr
		}

		if tok == closing {
			return nil
		}

		if open == '{' {
			// tok is a key: drain its value.
			sErr := skipJSONValue(dec)
			if sErr != nil {
				return sErr
			}

			continue
		}

		// open == '[': tok is an element; nested containers must be walked
		// recursively or their inner closes would terminate our scan early.
		if nested, isNested := tok.(json.Delim); isNested {
			nErr := skipDelimited(dec, nested)
			if nErr != nil {
				return nErr
			}
		}
	}
}

// opposite returns the JSON delimiter that closes open.
func opposite(open json.Delim) json.Delim {
	if open == '{' {
		return '}'
	}

	return ']'
}

// Decide picks the destination.
//
// Priority:
//  1. alive peers advertising the model and not busy → best scored;
//  2. else if this node has the model → local (no point dialing a peer that
//     would 404);
//  3. else any alive known-state peer → least loaded (the remote produces
//     the authoritative Ollama-format error);
//  4. else if peers exist but every known one is busy → reject with 503;
//  5. else (no peers at all) → local.
func Decide(peers []membership.Peer, self SelfView, req Request, _ time.Time) Decision {
	if !req.HasModel {
		return local("no-model")
	}

	candidates, fallback := collectCandidates(peers, req.Model)

	if len(candidates) > 0 {
		best := candidates[bestCandidate(candidates)]

		return remote(best.peer.ID, best.peer.Addr, "model-candidate")
	}

	if hasModel(self.Models, req.Model) {
		return local("self-has-model")
	}

	if len(fallback) > 0 {
		best := fallback[bestCandidate(fallback)]

		return remote(best.peer.ID, best.peer.Addr, "least-loaded")
	}

	for i := range peers {
		if peers[i].State != nil && peers[i].Addr != "" {
			return Decision{
				Action:   ActionReject,
				PeerID:   "",
				PeerAddr: "",
				Reason:   "all-peers-busy",
			}
		}
	}

	return local("no-peers")
}

func local(reason string) Decision {
	return Decision{
		Action:   ActionLocal,
		PeerID:   "",
		PeerAddr: "",
		Reason:   reason,
	}
}

// AggregateModels merges the local registry with every synced peer's models,
// deduplicating by name and keeping the largest reported size.
func AggregateModels(self []tunnelfb.ModelEntry, peers []membership.Peer) []tunnelfb.ModelEntry {
	index := make(map[string]tunnelfb.ModelEntry, len(self))

	add := func(entry tunnelfb.ModelEntry) {
		existing, ok := index[entry.Name]
		if !ok || entry.Size > existing.Size {
			index[entry.Name] = entry
		}
	}

	for _, entry := range self {
		add(entry)
	}

	for i := range peers {
		peer := &peers[i]

		if peer.State == nil {
			continue
		}

		for _, entry := range peer.State.Models {
			add(entry)
		}
	}

	out := make([]tunnelfb.ModelEntry, 0, len(index))
	for name := range index {
		out = append(out, index[name])
	}

	slices.SortFunc(out, func(x, y tunnelfb.ModelEntry) int {
		return strings.Compare(x.Name, y.Name)
	})

	return out
}

func remote(peerID, peerAddr, reason string) Decision {
	return Decision{
		Action:   ActionRemote,
		PeerID:   peerID,
		PeerAddr: peerAddr,
		Reason:   reason,
	}
}

type candidate struct {
	peer membership.Peer
	load uint8
	free uint64
}

// collectCandidates splits alive non-busy peers into those advertising the
// requested model and the rest (least-loaded fallback pool). Both slices are
// preallocated to their exact sizes with a counting pass first, so the hot
// path never over-reserves len(peers) slots when only a few peers qualify.
func collectCandidates(peers []membership.Peer, model string) ([]candidate, []candidate) {
	matchedCount, othersCount := countCandidates(peers, model)

	matched := make([]candidate, 0, matchedCount)
	others := make([]candidate, 0, othersCount)

	for i := range peers {
		peer := &peers[i]
		if !isCandidate(peer) {
			continue
		}

		entry := candidate{
			peer: *peer,
			load: peer.State.LoadPercent,
			free: freeVRAM(peer.State),
		}

		if hasModel(peer.State.Models, model) {
			matched = append(matched, entry)
		}

		others = append(others, entry)
	}

	return matched, others
}

// isCandidate reports whether a fully-synced, reachable peer is eligible for
// routing: not claimed by a local user, not overloaded, and sharing its node.
func isCandidate(peer *membership.Peer) bool {
	if peer.State == nil || peer.Addr == "" {
		return false // never fully synced — nothing to score on
	}

	if peer.State.UserOccupied || peer.State.LoadPercent >= DefaultLoadCeiling {
		return false // busy
	}

	return peer.State.Shared
}

// countCandidates sizes the collectCandidates return slices exactly: matched
// peers also count toward the others pool, mirroring the build loop.
func countCandidates(peers []membership.Peer, model string) (int, int) {
	matched := 0
	others := 0

	for i := range peers {
		peer := &peers[i]
		if !isCandidate(peer) {
			continue
		}

		if hasModel(peer.State.Models, model) {
			matched++
		}

		others++
	}

	return matched, others
}

// rttUnknown is the "never measured" sentinel; known RTTs always beat it on
// a tie so measured peers are preferred over blind picks.
const rttUnknown = 0

// betterRTT reports whether one round-trip measurement beats another for
// routing purposes: lower known value wins, a measurement beats an unknown,
// two unknowns are equal.
func betterRTT(candidateMS, incumbentMS uint32) bool {
	switch {
	case candidateMS == incumbentMS:
		return false
	case incumbentMS == rttUnknown:
		return true
	case candidateMS == rttUnknown:
		return false
	default:
		return candidateMS < incumbentMS
	}
}

// beats reports whether cand wins over incumbent under the routing order:
// least loaded first, then most free VRAM, then lowest measured RTT (a real
// measurement beats an unknown), then stable ID order for determinism.
func beats(cand, incumbent candidate) bool {
	if cand.load != incumbent.load {
		return cand.load < incumbent.load
	}

	if cand.free != incumbent.free {
		return cand.free > incumbent.free
	}

	if cand.peer.RTTMs != incumbent.peer.RTTMs {
		return betterRTT(cand.peer.RTTMs, incumbent.peer.RTTMs)
	}

	return cand.peer.ID < incumbent.peer.ID
}

// bestCandidate returns the index of the winner under the beats order.
func bestCandidate(cands []candidate) int {
	best := 0

	for i := 1; i < len(cands); i++ {
		if beats(cands[i], cands[best]) {
			best = i
		}
	}

	return best
}

func freeVRAM(state *tunnelfb.NodeStateInfo) uint64 {
	if state.VRAMUsedMB >= state.VRAMTotalMB {
		return 0
	}

	return state.VRAMTotalMB - state.VRAMUsedMB
}

// hasModel matches exact names and tag-less requests ("llama3.2" matches
// "llama3.2:latest" but not "llama3.2:7b").
func hasModel(models []tunnelfb.ModelEntry, requested string) bool {
	tagPrefix := requested + ":"

	return slices.ContainsFunc(models, func(entry tunnelfb.ModelEntry) bool {
		name := entry.Name

		return name == requested || strings.HasPrefix(name, tagPrefix)
	})
}
