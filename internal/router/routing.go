package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
)

// RoutingSettingKey is the store/settings key holding the cluster-wide model
// routing table as a JSON array of RoutingRule.
const RoutingSettingKey = "model_routing"

// errInvalidRoutingRules wraps a JSON parse failure in ParseRoutingRules.
var errInvalidRoutingRules = errors.New("model_routing requires a JSON array of routing rules")

// errRoutingRuleMissingModel marks a rule with no model in ParseRoutingRules.
var errRoutingRuleMissingModel = errors.New("routing rule missing model")

// ParseRoutingRules decodes a persisted settings value into a rules slice,
// validating that every rule names a model and that no unknown fields are
// present (rejects typos in field names). Empty value / "[]" / "null" yield
// an empty slice without error. The returned slice is a fresh copy.
func ParseRoutingRules(value string) ([]RoutingRule, error) {
	if value == "" || value == "[]" || value == "null" {
		return nil, nil
	}

	var rules []RoutingRule

	dec := json.NewDecoder(strings.NewReader(value))
	dec.DisallowUnknownFields()

	decodeErr := dec.Decode(&rules)
	if decodeErr != nil {
		return nil, fmt.Errorf("%w: %w", errInvalidRoutingRules, decodeErr)
	}

	for i := range rules {
		if rules[i].Model == "" {
			return nil, fmt.Errorf("%w: rule %d", errRoutingRuleMissingModel, i)
		}
	}

	return rules, nil
}

// RoutingRule maps a model name to a target node and optional fallbacks.
// Rules are cluster-wide (stored as a JSON blob in settings, LWW-replicated).
type RoutingRule struct {
	Model         string `json:"model"`
	TargetNode    string `json:"target_node"`
	FallbackNode  string `json:"fallback_node"`
	FallbackModel string `json:"fallback_model"`
}

// RoutingTable holds an ordered list of routing rules.
type RoutingTable struct {
	rules []RoutingRule
}

// NewRoutingTable creates a RoutingTable from a set of rules.
// Returns nil for an empty set (no-op path in DecideWithTable).
func NewRoutingTable(rules []RoutingRule) *RoutingTable {
	if len(rules) == 0 {
		return nil
	}

	cp := make([]RoutingRule, len(rules))
	copy(cp, rules)

	return &RoutingTable{rules: cp}
}

// Match finds the best rule for a model name.
// Priority: exact match > longest prefix (rule without tag matches any tag).
func (t *RoutingTable) Match(model string) *RoutingRule {
	if t == nil {
		return nil
	}

	var (
		bestPrefix    *RoutingRule
		bestPrefixLen int
	)

	for i := range t.rules {
		rule := &t.rules[i]

		if rule.Model == model {
			return rule
		}

		if !strings.Contains(rule.Model, ":") &&
			strings.HasPrefix(model, rule.Model+":") &&
			len(rule.Model) > bestPrefixLen {
			bestPrefix = rule
			bestPrefixLen = len(rule.Model)
		}
	}

	return bestPrefix
}

// DecideWithTable consults the routing table before falling back to the
// default Decide logic. A nil table means no routing table is configured
// and Decide is called directly.
func DecideWithTable(
	table *RoutingTable,
	peers []membership.Peer,
	self SelfView,
	req Request,
	now time.Time,
) Decision {
	if !req.HasModel {
		return local("no-model")
	}

	if table == nil {
		return Decide(peers, self, req, now)
	}

	rule := table.Match(req.Model)
	if rule == nil {
		return Decide(peers, self, req, now)
	}

	if rule.TargetNode != "" {
		if d := decideNode(peers, rule.TargetNode, self.ID, "rule-target"); d != nil {
			return *d
		}
	}

	if rule.FallbackNode != "" {
		if d := decideNode(peers, rule.FallbackNode, "", "rule-fallback-node"); d != nil {
			return *d
		}
	}

	if rule.FallbackModel != "" {
		fallback := Decide(peers, self, Request{
			Model:     rule.FallbackModel,
			HasModel:  true,
			NumCtx:    0,
			HasNumCtx: false,
		}, now)
		fallback.Reason = "rule-fallback-model"

		return fallback
	}

	return Decide(peers, self, req, now)
}

func findPeerByID(peers []membership.Peer, id string) *membership.Peer {
	for i := range peers {
		if peers[i].ID == id {
			return &peers[i]
		}
	}

	return nil
}

func decideNode(peers []membership.Peer, nodeID, selfID, reason string) *Decision {
	if nodeID == selfID {
		self := local("rule-target-self")

		return &self
	}

	peer := findPeerByID(peers, nodeID)
	if peer == nil || !isPeerAvailable(peer) {
		return nil
	}

	remote := remote(peer.ID, peer.Addr, reason)

	return &remote
}

func isPeerAvailable(peer *membership.Peer) bool {
	if peer.State == nil || peer.Addr == "" {
		return false
	}

	if peer.State.UserOccupied || peer.State.LoadPercent >= DefaultLoadCeiling {
		return false
	}

	if !peer.State.Shared {
		return false
	}

	return true
}

// Rules returns a copy of the routing table's rules, safe to mutate by the
// caller without affecting the live table.
func (t *RoutingTable) Rules() []RoutingRule {
	if t == nil {
		return nil
	}

	out := make([]RoutingRule, len(t.rules))
	copy(out, t.rules)

	return out
}
