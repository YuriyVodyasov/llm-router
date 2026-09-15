package router

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

func TestMatchExact(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
		{Model: "llama3.2", TargetNode: "gpu-2"},
	})

	rule := table.Match("llama3.2:70b")

	assert.Equal(t, "gpu-1", rule.TargetNode, "exact match wins over prefix")
}

func TestMatchPrefix(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2", TargetNode: "gpu-2"},
	})

	rule := table.Match("llama3.2:latest")

	assert.Equal(t, "gpu-2", rule.TargetNode)
}

func TestMatchPrefixLongest(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2", TargetNode: "gpu-2"},
		{Model: "qwen2.5", TargetNode: "cpu-1"},
	})

	rule := table.Match("llama3.2:70b")

	assert.Equal(t, "gpu-2", rule.TargetNode)
}

func TestMatchMiss(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2", TargetNode: "gpu-1"},
	})

	assert.Nil(t, table.Match("gpt-4"))
}

func TestMatchTaggedRuleDoesNotPrefix(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
	})

	assert.Nil(t, table.Match("llama3.2:latest"), "tagged rule must not match other tags")
}

func TestMatchNilTable(t *testing.T) {
	var table *RoutingTable

	assert.Nil(t, table.Match("llama3.2"))
}

func TestMatchEmptyTable(t *testing.T) {
	table := NewRoutingTable(nil)

	assert.Nil(t, table.Match("llama3.2"))
}

func TestDecideWithTableTargetOK(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", withModels("llama3.2:70b")),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "gpu-1", d.PeerID)
	assert.Equal(t, "rule-target", d.Reason)
}

func TestDecideWithTableTargetSelf(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "self-node"},
	})

	d := DecideWithTable(table, nil, SelfView{ID: "self-node"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "rule-target-self", d.Reason)
}

func TestDecideWithTableTargetBusyFallbackNode(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackNode: "cloud-gw"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.UserOccupied = true
		}),
		peerWith("cloud-gw", nil),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "cloud-gw", d.PeerID)
	assert.Equal(t, "rule-fallback-node", d.Reason)
}

func TestDecideWithTableTargetBusyFallbackModel(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackModel: "gpt-4"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.UserOccupied = true
		}),
		peerWith("openai-gw", withModels("gpt-4")),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "openai-gw:4433", d.PeerAddr)
	assert.Equal(t, "rule-fallback-model", d.Reason)
}

func TestDecideWithTableTargetOverloadedFallbackNode(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackNode: "cloud-gw"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.LoadPercent = DefaultLoadCeiling
		}),
		peerWith("cloud-gw", nil),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "cloud-gw", d.PeerID)
	assert.Equal(t, "rule-fallback-node", d.Reason)
}

func TestDecideWithTableTargetNotSharedFallbackNode(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackNode: "cloud-gw"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.Shared = false
		}),
		peerWith("cloud-gw", nil),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "cloud-gw", d.PeerID)
	assert.Equal(t, "rule-fallback-node", d.Reason)
}

func TestDecideWithTableNoRule(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", withModels("llama3.2:70b")),
	}

	d := DecideWithTable(table, peers, SelfView{},
		Request{Model: "qwen2.5:7b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "least-loaded", d.Reason, "no matching rule → default Decide")
}

func TestDecideWithTableNilTable(t *testing.T) {
	peers := []membership.Peer{
		peerWith("a", withModels("m")),
	}

	d := DecideWithTable(nil, peers, SelfView{},
		Request{Model: "m", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "model-candidate", d.Reason)
}

func TestDecideWithTableNoModel(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2", TargetNode: "gpu-1"},
	})

	d := DecideWithTable(table, nil, SelfView{}, Request{}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "no-model", d.Reason)
}

func TestDecideWithTableTargetNotInCluster(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackNode: "cloud-gw"},
	})
	peers := []membership.Peer{
		peerWith("cloud-gw", nil),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionRemote, d.Action)
	assert.Equal(t, "cloud-gw", d.PeerID)
	assert.Equal(t, "rule-fallback-node", d.Reason)
}

func TestDecideWithTableFallbackNodeBusyFallback(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackNode: "cloud-gw"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.UserOccupied = true
		}),
		peerWith("cloud-gw", func(s *tunnelfb.NodeStateInfo) {
			s.LoadPercent = DefaultLoadCeiling
		}),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionReject, d.Action, "fallback node busy → no dead remote, default Decide rejects all-busy")
}

func TestDecideWithTableTargetNotInClusterNoFallback(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1"},
	})

	d := DecideWithTable(table, nil, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "no-peers", d.Reason, "no fallback configured → default Decide")
}

func TestDecideWithTableFallbackModelLocal(t *testing.T) {
	self := SelfView{Models: []tunnelfb.ModelEntry{{Name: "gpt-4"}}}
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackModel: "gpt-4"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.UserOccupied = true
		}),
	}

	d := DecideWithTable(table, peers, self,
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionLocal, d.Action)
	assert.Equal(t, "rule-fallback-model", d.Reason, "fallback model exists locally")
}

func TestDecideWithTableFallbackModelAllBusyReject(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{
		{Model: "llama3.2:70b", TargetNode: "gpu-1", FallbackModel: "gpt-4"},
	})
	peers := []membership.Peer{
		peerWith("gpu-1", func(s *tunnelfb.NodeStateInfo) {
			withModels("llama3.2:70b")(s)
			s.UserOccupied = true
		}),
	}

	d := DecideWithTable(table, peers, SelfView{ID: "ingress-1"},
		Request{Model: "llama3.2:70b", HasModel: true}, now())

	assert.Equal(t, ActionReject, d.Action)
	assert.Equal(t, "rule-fallback-model", d.Reason)
}

func TestNewRoutingTableNilForEmpty(t *testing.T) {
	assert.Nil(t, NewRoutingTable(nil))
	assert.Nil(t, NewRoutingTable([]RoutingRule{}))
}

func TestNewRoutingTableCopiesSlice(t *testing.T) {
	rules := []RoutingRule{{Model: "x", TargetNode: "y"}}
	table := NewRoutingTable(rules)

	rules[0].Model = "mutated"

	assert.Equal(t, "x", table.rules[0].Model, "must not be affected by caller mutation")
}

func TestParseRoutingRulesEmptyVariants(t *testing.T) {
	for _, v := range []string{"", "[]", "null"} {
		rules, err := ParseRoutingRules(v)
		require.NoError(t, err)
		assert.Empty(t, rules, "empty variant %q yields no rules", v)
	}
}

func TestParseRoutingRulesValid(t *testing.T) {
	rules, err := ParseRoutingRules(`[{"model":"llama3.2","target_node":"gpu-1","fallback_node":"cloud"}]`)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	assert.Equal(t, "llama3.2", rules[0].Model)
	assert.Equal(t, "gpu-1", rules[0].TargetNode)
	assert.Equal(t, "cloud", rules[0].FallbackNode)
}

func TestParseRoutingRulesRejectsGarbage(t *testing.T) {
	_, err := ParseRoutingRules("not-json")
	require.ErrorContains(t, err, "requires a JSON array of routing rules")
}

func TestParseRoutingRulesRejectsMissingModel(t *testing.T) {
	_, err := ParseRoutingRules(`[{"target_node":"gpu-1"}]`)
	require.ErrorContains(t, err, "routing rule missing model")
}

func TestParseRoutingRulesRejectsUnknownField(t *testing.T) {
	_, err := ParseRoutingRules(`[{"model":"x","targt_node":"n"}]`)
	require.Error(t, err)
	require.ErrorContains(t, err, "requires a JSON array of routing rules")
}

func TestRoutingTableRulesReturnsCopy(t *testing.T) {
	table := NewRoutingTable([]RoutingRule{{Model: "x", TargetNode: "y"}})

	rules := table.Rules()
	rules[0].Model = "mutated"

	require.NotNil(t, table.Match("x"))
	assert.Nil(t, table.Match("mutated"), "mutating the returned slice must not affect the table")
}
