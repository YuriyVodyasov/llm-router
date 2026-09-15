package management

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

// fixture wires a Manager over a real temp store plus capturing apply
// callbacks, so tests can assert what reached the "runtime" and the DB alike.
type fixture struct {
	store   *store.Store
	manager *Manager

	manual      *bool // last applied manual override (nil = auto)
	share       *bool // last applied share opt-out
	routing     []router.RoutingRule
	routingRead []router.RoutingRule
	bumps       int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	return newFixtureOn(t, nil)
}

// newFixtureOn builds a fixture over a caller-provided store (nil opens a
// fresh one); restore tests use it to replay a boot against DB written by an
// earlier fixture.
func newFixtureOn(t *testing.T, st *store.Store) *fixture {
	t.Helper()

	if st == nil {
		var err error

		st, err = store.Open(context.Background(), filepath.Join(t.TempDir(), "node.db"))
		require.NoError(t, err)

		t.Cleanup(func() { _ = st.Close(context.Background()) })
	}

	fx := &fixture{store: st}

	fx.manager = New(Config{
		Store:  st,
		SelfID: func() string { return "node-test" },
		ApplyOccupied: func(occupied bool) {
			if occupied {
				fx.manual = new(bool)
				*fx.manual = true
			} else {
				fx.manual = nil
			}
		},
		ApplyShare: func(shared bool) {
			fx.share = new(bool)
			*fx.share = shared
		},
		ApplyRouting: func(rules []router.RoutingRule) {
			fx.routing = rules
		},
		RoutingRules: func() []router.RoutingRule {
			return fx.routingRead
		},
		Bump: func() {
			fx.bumps++
		},
	})

	return fx
}

func TestSetOccupiedPersistsAndBumps(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetOccupied(ctx, true))
	require.NotNil(t, fx.manual)
	assert.True(t, *fx.manual, "manual override must occupy")
	assert.Equal(t, 1, fx.bumps, "toggle must bump the generation")

	setting, found, err := fx.store.GetSetting(ctx, OccupiedSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "true", setting.Value)
	assert.Equal(t, "node-test", setting.Writer)

	require.NoError(t, fx.manager.SetOccupied(ctx, false))
	assert.Nil(t, fx.manual, "clear must drop the override")
	assert.Equal(t, 2, fx.bumps)
}

func TestRestoreOccupiedReappliesOverrideOnBoot(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetOccupied(ctx, true))

	// A fresh manager (nothing applied yet) restores the persisted override.
	fresh := newFixtureOn(t, fx.store)

	fresh.manager.Restore(ctx)

	require.NotNil(t, fresh.manual, "override must survive restart")
	assert.True(t, *fresh.manual)

	// An explicit "false" means auto: nothing to restore.
	require.NoError(t, fx.manager.SetOccupied(ctx, false))

	auto := newFixtureOn(t, fx.store)

	auto.manager.Restore(ctx)

	assert.Nil(t, auto.manual, "false must not reapply an override")
}

// TestSetSettingRoutesReservedKeyThroughOccupied: editing user_occupied via
// the generic settings path must move the manual override together with the
// DB row, never one without the other.
func TestSetSettingRoutesReservedKeyThroughOccupied(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetSetting(ctx, OccupiedSettingKey, "true"))

	require.NotNil(t, fx.manual)
	assert.True(t, *fx.manual)

	stored, found, err := fx.store.GetSetting(ctx, OccupiedSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "true", stored.Value)

	require.NoError(t, fx.manager.SetSetting(ctx, OccupiedSettingKey, "false"))

	assert.Nil(t, fx.manual, "false clears the override back to auto")

	stored, found, err = fx.store.GetSetting(ctx, OccupiedSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "false", stored.Value)
}

// TestSetSettingRejectsNonBoolOccupied: garbage must be rejected before
// touching either the runtime or the store.
func TestSetSettingRejectsNonBoolOccupied(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	err := fx.manager.SetSetting(ctx, OccupiedSettingKey, "banana")
	require.ErrorContains(t, err, "requires true or false")

	assert.Nil(t, fx.manual, "detector untouched on invalid input")

	_, found, getErr := fx.store.GetSetting(ctx, OccupiedSettingKey)
	require.NoError(t, getErr)
	assert.False(t, found, "store untouched on invalid input")
}

// TestSetSettingPassesThroughOrdinaryKeys: non-reserved keys keep the plain
// persist+bump behavior.
func TestSetSettingPassesThroughOrdinaryKeys(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	bumpsBefore := fx.bumps

	require.NoError(t, fx.manager.SetSetting(ctx, "beta_flags", "off"))

	assert.Equal(t, bumpsBefore+1, fx.bumps, "generation bumped for replication")

	stored, found, err := fx.store.GetSetting(ctx, "beta_flags")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "off", stored.Value)
}

// TestSetSettingRoutesShareThroughReservedKey: the reserved "share" key must
// toggle the runtime opt-out and persist, never fall through to the generic
// editor, and reject non-boolean values.
func TestSetSettingRoutesShareThroughReservedKey(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetSetting(ctx, ShareSettingKey, "false"))
	require.NotNil(t, fx.share)
	assert.False(t, *fx.share, "opt-out must apply to the runtime")

	stored, found, err := fx.store.GetSetting(ctx, ShareSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "false", stored.Value)

	err = fx.manager.SetSetting(ctx, ShareSettingKey, "banana")
	require.ErrorContains(t, err, "requires true or false")
	assert.False(t, *fx.share, "invalid input must not apply")
}

// TestRestoreShareReappliesOptOutOnBoot: a persisted "false" opt-out survives
// restart.
func TestRestoreShareReappliesOptOutOnBoot(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetShare(ctx, false))

	fresh := newFixtureOn(t, fx.store)

	fresh.manager.Restore(ctx)

	require.NotNil(t, fresh.share, "opt-out must be restored from settings")
	assert.False(t, *fresh.share)
}

func TestSetRoutingSettingPersistsBumpsAndInstalls(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)
	value := `[{"model":"llama3.2:70b","target_node":"gpu-1","fallback_node":"cloud-gw"}]`

	require.NoError(t, fx.manager.SetSetting(ctx, router.RoutingSettingKey, value))

	require.Len(t, fx.routing, 1, "table must be installed on the runtime")
	assert.Equal(t, "gpu-1", fx.routing[0].TargetNode)

	assert.Equal(t, 1, fx.bumps, "generation bumped for replication")

	stored, found, err := fx.store.GetSetting(ctx, router.RoutingSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, value, stored.Value)
	assert.Equal(t, "node-test", stored.Writer)
}

func TestSetRoutingSettingEmptyClearsTable(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetSetting(ctx, router.RoutingSettingKey, `[{"model":"m","target_node":"t"}]`))
	require.Len(t, fx.routing, 1)

	require.NoError(t, fx.manager.SetSetting(ctx, router.RoutingSettingKey, "[]"))
	assert.Nil(t, fx.routing, "empty table clears the runtime state")

	require.NoError(t, fx.manager.SetSetting(ctx, router.RoutingSettingKey, "null"))
	assert.Nil(t, fx.routing)
}

func TestSetRoutingSettingRejectsInvalidJSON(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	err := fx.manager.SetSetting(ctx, router.RoutingSettingKey, "not-json")
	require.ErrorContains(t, err, "requires a JSON array of routing rules")

	assert.Nil(t, fx.routing, "runtime untouched on invalid input")
	assert.Zero(t, fx.bumps, "no gen bump on invalid input")

	_, found, getErr := fx.store.GetSetting(ctx, router.RoutingSettingKey)
	require.NoError(t, getErr)
	assert.False(t, found, "store untouched on invalid input")
}

func TestSetRoutingSettingRejectsMissingModel(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	err := fx.manager.SetSetting(ctx, router.RoutingSettingKey, `[{"target_node":"gpu-1"}]`)
	require.ErrorContains(t, err, "missing model")

	assert.Nil(t, fx.routing)
}

func TestSetRoutingTableReplacesFullSet(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	rules := []router.RoutingRule{{Model: "qwen", TargetNode: "cpu-1"}}

	require.NoError(t, fx.manager.SetRoutingTable(ctx, rules))

	require.Len(t, fx.routing, 1)
	assert.Equal(t, "cpu-1", fx.routing[0].TargetNode)

	stored, found, err := fx.store.GetSetting(ctx, router.RoutingSettingKey)
	require.NoError(t, err)
	require.True(t, found)
	assert.JSONEq(t,
		`[{"model":"qwen","target_node":"cpu-1","fallback_node":"","fallback_model":""}]`,
		stored.Value)
}

func TestRestoreRoutingReappliesTableOnBoot(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	require.NoError(t, fx.manager.SetSetting(ctx, router.RoutingSettingKey, `[{"model":"qwen","target_node":"cpu-1"}]`))

	fresh := newFixtureOn(t, fx.store)

	fresh.manager.Restore(ctx)

	require.Len(t, fresh.routing, 1)
	assert.Equal(t, "cpu-1", fresh.routing[0].TargetNode)
}

func TestRestoreRoutingSurvivesInvalidValue(t *testing.T) {
	ctx := context.Background()
	fx := newFixture(t)

	_, err := fx.store.PutSetting(ctx, router.RoutingSettingKey, "not-json", "node-test")
	require.NoError(t, err)

	fx.manager.Restore(ctx)

	assert.Nil(t, fx.routing, "invalid stored value must not install a table")
}

func TestSetRoutingSettingEmptyVariants(t *testing.T) {
	for _, value := range []string{"", "[]", "null"} {
		t.Run(value, func(t *testing.T) {
			fx := newFixture(t)

			require.NoError(t, fx.manager.SetSetting(t.Context(), router.RoutingSettingKey, value))
			assert.Nil(t, fx.routing, "no rules, no table")
		})
	}
}

func TestRoutingRulesReadsThroughCallback(t *testing.T) {
	fx := newFixture(t)
	fx.routingRead = []router.RoutingRule{{Model: "m", TargetNode: "t"}}

	assert.Equal(t, fx.routingRead, fx.manager.RoutingRules())
}
