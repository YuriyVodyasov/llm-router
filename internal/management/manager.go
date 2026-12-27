// Package management owns the node's cluster settings API: the reserved
// user_occupied and share toggles route through their subsystem handlers, the
// generic editor persists plain replicated settings, and the model routing
// table parses + installs itself. Runtime-agnostic: all node state lives
// behind the Config callbacks.
package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/YuriyVodyasov/llm-router/internal/router"
	"github.com/YuriyVodyasov/llm-router/internal/store"
)

// Reserved keys: edits route through dedicated subsystem handlers so the
// runtime state and the DB never diverge, whatever client used the generic
// editor.
const (
	// OccupiedSettingKey holds the manual user_occupied override; absent
	// means auto.
	OccupiedSettingKey = "user_occupied"
	// ShareSettingKey holds the share (inbound routing) opt-out; absent
	// means shared.
	ShareSettingKey = "share"
)

// errOccupiedValue rejects non-boolean values for OccupiedSettingKey.
var errOccupiedValue = errors.New("user_occupied requires true or false")

// errShareValue rejects non-boolean values for ShareSettingKey.
var errShareValue = errors.New("share requires true or false")

// SettingsStore is the persistence subset of *store.Store the manager needs.
// The manager never reads runtime fields through it, only the settings table.
type SettingsStore interface {
	// PutSetting upserts key with a writer stamp and a monotonic version.
	PutSetting(ctx context.Context, key, value, writer string) (store.Setting, error)
	// GetSetting returns the stored setting; found is false when absent.
	GetSetting(ctx context.Context, key string) (store.Setting, bool, error)
}

// Config wires the manager to the running node. Store persists settings
// stamped with SelfID's value; every successful change calls Bump so the next
// announcement carries it. The apply callbacks install the change on the
// runtime's state — the manager never touches runtime internals itself.
type Config struct {
	Store  SettingsStore
	SelfID func() string

	// ApplyOccupied installs the manual user_occupied override; false
	// clears it back to auto.
	ApplyOccupied func(occupied bool)
	// ApplyShare applies the share (inbound routing) opt-out.
	ApplyShare func(shared bool)
	// ApplyRouting installs a parsed routing rules set; nil clears the
	// active table.
	ApplyRouting func(rules []router.RoutingRule)
	// RoutingRules returns the active rules for the console editor.
	RoutingRules func() []router.RoutingRule
	// Bump advances the announcement generation after a change.
	Bump func()
}

// Manager implements the node's cluster settings API.
type Manager struct {
	cfg Config
}

// New builds a Manager over cfg.
func New(cfg Config) *Manager {
	return &Manager{cfg: cfg}
}

// SetOccupied persists a manual override and installs it; false clears it.
func (m *Manager) SetOccupied(ctx context.Context, occupied bool) error {
	err := m.put(ctx, OccupiedSettingKey, strconv.FormatBool(occupied))
	if err != nil {
		return err
	}

	m.cfg.ApplyOccupied(occupied)
	m.cfg.Bump()

	return nil
}

// SetShare persists the share opt-out and installs it.
func (m *Manager) SetShare(ctx context.Context, shared bool) error {
	err := m.put(ctx, ShareSettingKey, strconv.FormatBool(shared))
	if err != nil {
		return err
	}

	m.cfg.ApplyShare(shared)
	m.cfg.Bump()

	slog.Info("cluster: share set", "share", shared)

	return nil
}

// SetSetting stores a cluster setting as this node. The reserved keys route
// through their dedicated handlers so subsystem state and DB stay consistent.
func (m *Manager) SetSetting(ctx context.Context, key, value string) error {
	switch key {
	case OccupiedSettingKey:
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("%w: got %q", errOccupiedValue, value)
		}

		return m.SetOccupied(ctx, parsed)
	case ShareSettingKey:
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("%w: got %q", errShareValue, value)
		}

		return m.SetShare(ctx, parsed)
	case router.RoutingSettingKey:
		return m.setRoutingValue(ctx, value)
	default:
		return m.putAndBump(ctx, key, value)
	}
}

// SetRoutingTable persists a full rules set as the cluster routing table,
// validating and replicating through the settings channel. It is the console
// editor's write seam; RoutingRules is its read pair.
func (m *Manager) SetRoutingTable(ctx context.Context, rules []router.RoutingRule) error {
	data, err := json.Marshal(rules)
	if err != nil {
		return fmt.Errorf("encode routing rules: %w", err)
	}

	return m.setRoutingValue(ctx, string(data))
}

// RoutingRules returns the active cluster routing rules for the console
// editor; empty when none are configured.
func (m *Manager) RoutingRules() []router.RoutingRule {
	return m.cfg.RoutingRules()
}

// Restore reapplies persisted state on boot: the manual occupied override
// ("true"), the share opt-out ("false") and the routing table. Absent or
// invalid values leave the runtime at its defaults; nothing is re-persisted
// or re-bumped.
func (m *Manager) Restore(ctx context.Context) {
	m.restoreOccupied(ctx)
	m.restoreShare(ctx)
	m.restoreRouting(ctx)
}

// put persists one setting stamped with this node's identity.
func (m *Manager) put(ctx context.Context, key, value string) error {
	_, err := m.cfg.Store.PutSetting(ctx, key, value, m.cfg.SelfID())
	if err != nil {
		return fmt.Errorf("persist setting %q: %w", key, err)
	}

	return nil
}

// putAndBump persists a plain setting and advances the announcement
// generation so the next sync carries it.
func (m *Manager) putAndBump(ctx context.Context, key, value string) error {
	err := m.put(ctx, key, value)
	if err != nil {
		return err
	}

	m.cfg.Bump()

	return nil
}

// setRoutingValue parses a settings value into a rules set, persists it and
// installs it; an empty value clears the runtime table.
func (m *Manager) setRoutingValue(ctx context.Context, value string) error {
	rules, err := router.ParseRoutingRules(value)
	if err != nil {
		return fmt.Errorf("parse routing table: %w", err)
	}

	err = m.put(ctx, router.RoutingSettingKey, value)
	if err != nil {
		return err
	}

	m.cfg.ApplyRouting(rules)
	m.cfg.Bump()

	slog.Info("cluster: routing table updated", "rules", len(rules))

	return nil
}

// restoreOccupied reapplies a persisted "true" override on boot.
func (m *Manager) restoreOccupied(ctx context.Context) {
	setting, found, err := m.cfg.Store.GetSetting(ctx, OccupiedSettingKey)
	if err != nil || !found || setting.Value != "true" {
		return
	}

	m.cfg.ApplyOccupied(true)

	slog.Info("occupied: restored manual override from settings")
}

// restoreShare reapplies a persisted "false" opt-out on boot.
func (m *Manager) restoreShare(ctx context.Context) {
	setting, found, err := m.cfg.Store.GetSetting(ctx, ShareSettingKey)
	if err != nil || !found || setting.Value != "false" {
		return
	}

	m.cfg.ApplyShare(false)

	slog.Info("cluster: restored share opt-out from settings")
}

// restoreRouting reapplies a persisted routing table on boot; a corrupt value
// is logged and ignored rather than installed.
func (m *Manager) restoreRouting(ctx context.Context) {
	setting, found, err := m.cfg.Store.GetSetting(ctx, router.RoutingSettingKey)
	if err != nil || !found {
		return
	}

	rules, err := router.ParseRoutingRules(setting.Value)
	if err != nil {
		slog.Warn("cluster: restore routing table", "error", err)

		return
	}

	m.cfg.ApplyRouting(rules)

	slog.Info("cluster: restored routing table from settings")
}
