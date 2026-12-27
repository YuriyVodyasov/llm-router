package membership

import (
	"encoding/json"
	"time"

	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// Snapshots exports alive peers for the SQLite startup cache.
func (t *Table) Snapshots(now time.Time) []store.PeerSnapshot {
	alive := t.Alive(now)

	out := make([]store.PeerSnapshot, 0, len(alive))

	for i := range alive {
		peer := &alive[i]

		stateJSON, err := json.Marshal(peer.State)
		if err != nil {
			continue // unreachable for plain-data structs; skip defensively
		}

		out = append(out, store.PeerSnapshot{
			ID:        peer.ID,
			Addr:      peer.Addr,
			Gen:       peer.Gen,
			StateJSON: string(stateJSON),
			LastSeen:  peer.LastSeen,
		})
	}

	return out
}

// RestoreFromSnapshots loads the startup cache. Restored peers are known but
// not proven alive: LastSeen stays zero until discovery/state sync contacts
// them again, so Alive() excludes them from routing right away.
func (t *Table) RestoreFromSnapshots(snaps []store.PeerSnapshot) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, snap := range snaps {
		if snap.ID == "" || snap.ID == t.selfID {
			continue
		}

		var state *tunnelfb.NodeStateInfo

		if snap.StateJSON != "" {
			decoded := new(tunnelfb.NodeStateInfo)

			unmarshalErr := json.Unmarshal([]byte(snap.StateJSON), decoded)
			if unmarshalErr != nil {
				continue // corrupt snapshot row — gossip will refresh
			}

			state = decoded
		}

		if _, exists := t.peers[snap.ID]; !exists {
			t.markDirty()

			t.peers[snap.ID] = &Peer{
				ID:             snap.ID,
				Addr:           snap.Addr,
				Gen:            snap.Gen,
				LastSeen:       time.Time{},
				State:          state,
				RTTMs:          0,
				stateAppliedAt: time.Time{},
				loadObservedAt: time.Time{},
			}
		}
	}
}
