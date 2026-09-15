// Package management owns the cluster settings API: reserved toggles route
// through subsystem handlers, the generic editor persists plain replicated
// settings, and the routing table parses + installs itself. It is runtime-
// agnostic — node state lives behind the callbacks in Config.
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

// Reserved keys route through dedicated subsystem handlers so runtime state
// and the DB can never diverge regardless of which client edits them.
const (
	// OccupiedSettingKey holds the manual user_occupied override; absent means auto.
	OccupiedSettingKey = "user_occupied"
	// ShareSettingKey holds the share (inbound routing) opt-out; absent means shared.
	ShareSettingKey = "share"
)

var errOccupiedValue = errors.New("user_occupied requires true or false")

var errShareValue = errors.New("share requires true or false")

// SettingsStore is the persistence subset of *store.Store the manager needs.
// It never reads runtime fields, only the settings table.
type SettingsStore interface {
	// PutSetting upserts key with a writer stamp and a monotonic version.
	PutSetting(ctx context.Context, key, value, writer string) (store.Setting, error)
	// GetSetting returns the stored setting; found is false when absent.
	GetSetting(ctx context.Context, key string) (store.Setting, bool, error)
}

// Config wires the manager to the running node; successful changes stamp
// SelfID, bump the announcement generation, and install via the apply callbacks.
type Config struct {
	Store  SettingsStore
	SelfID func() string

	// ApplyOccupied installs the manual user_occupied override; false clears it.
	ApplyOccupied func(occupied bool)
	// ApplyShare applies the share (inbound routing) opt-out.
	ApplyShare func(shared bool)
	// ApplyRouting installs a parsed routing rules set; nil clears the table.
	ApplyRouting func(rules []router.RoutingRule)
	// RoutingRules returns the active rules for the console editor.
	RoutingRules func() []router.RoutingRule
	// Bump advances the announcement generation after a change.
	Bump func()
}

type Manager struct {
	cfg Config
}

func New(cfg Config) *Manager {
	return &Manager{cfg: cfg}
}

func (m *Manager) SetOccupied(ctx context.Context, occupied bool) error {
	err := m.put(ctx, OccupiedSettingKey, strconv.FormatBool(occupied))
	if err != nil {
		return err
	}

	m.cfg.ApplyOccupied(occupied)
	m.cfg.Bump()

	return nil
}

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

// SetSetting stores a cluster setting; reserved keys route through their
// dedicated handlers so runtime state and the DB stay consistent.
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

// SetRoutingTable persists a full rules set as the routing table via the
// settings channel; RoutingRules is its read pair.
func (m *Manager) SetRoutingTable(ctx context.Context, rules []router.RoutingRule) error {
	data, err := json.Marshal(rules)
	if err != nil {
		return fmt.Errorf("encode routing rules: %w", err)
	}

	return m.setRoutingValue(ctx, string(data))
}

// RoutingRules returns the active routing rules for the console editor.
func (m *Manager) RoutingRules() []router.RoutingRule {
	return m.cfg.RoutingRules()
}

// Restore reapplies persisted state on boot (occupied override, share
// opt-out, routing table); absent or invalid values leave the runtime at
// defaults and nothing is re-persisted.
func (m *Manager) Restore(ctx context.Context) {
	m.restoreOccupied(ctx)
	m.restoreShare(ctx)
	m.restoreRouting(ctx)
}

func (m *Manager) put(ctx context.Context, key, value string) error {
	_, err := m.cfg.Store.PutSetting(ctx, key, value, m.cfg.SelfID())
	if err != nil {
		return fmt.Errorf("persist setting %q: %w", key, err)
	}

	return nil
}

// putAndBump persists a plain setting and bumps the announcement generation.
func (m *Manager) putAndBump(ctx context.Context, key, value string) error {
	err := m.put(ctx, key, value)
	if err != nil {
		return err
	}

	m.cfg.Bump()

	return nil
}

// setRoutingValue parses a settings value into rules, persists and installs
// them; an empty value clears the runtime table.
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

func (m *Manager) restoreOccupied(ctx context.Context) {
	setting, found, err := m.cfg.Store.GetSetting(ctx, OccupiedSettingKey)
	if err != nil || !found || setting.Value != "true" {
		return
	}

	m.cfg.ApplyOccupied(true)

	slog.Info("occupied: restored manual override from settings")
}

func (m *Manager) restoreShare(ctx context.Context) {
	setting, found, err := m.cfg.Store.GetSetting(ctx, ShareSettingKey)
	if err != nil || !found || setting.Value != "false" {
		return
	}

	m.cfg.ApplyShare(false)

	slog.Info("cluster: restored share opt-out from settings")
}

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
