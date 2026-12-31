package sync

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"io"
	"slices"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
)

const maxCommittedFingerprints = 100_000

type committedFPItem struct {
	serverID string
	fp       [32]byte
}

// rawMessageFingerprint computes a deterministic SHA-256 fingerprint over ALL upstream fields
// of raw plus selfUID that can affect normalized/persisted SQLite state.
func rawMessageFingerprint(raw douyin.RawMessage, selfUID string) [32]byte {
	h := sha256.New()
	var buf [8]byte

	writeU64 := func(v uint64) {
		binary.LittleEndian.PutUint64(buf[:], v)
		_, _ = h.Write(buf[:])
	}
	writeBool := func(b bool) {
		if b {
			buf[0] = 1
		} else {
			buf[0] = 0
		}
		_, _ = h.Write(buf[:1])
	}
	writeStr := func(s string) {
		writeU64(uint64(len(s)))
		_, _ = io.WriteString(h, s)
	}

	writeStr(selfUID)
	writeStr(raw.ConvID)
	writeU64(raw.ConvType)
	writeU64(raw.ShortID)
	writeStr(raw.ServerID)
	writeU64(raw.CreatedAtUS)
	writeU64(uint64(raw.TimestampMS))
	writeU64(uint64(raw.VersionMS))
	writeU64(raw.Status)
	writeU64(raw.OrderInConv)
	writeU64(raw.TypeCode)
	writeStr(raw.SenderUID)
	writeStr(raw.SenderSecUID)
	writeStr(raw.RawContent)
	writeBool(raw.IsRecalled)
	writeBool(raw.Visible)
	writeStr(raw.TargetServerID)

	writeU64(uint64(len(raw.Ext)))
	if len(raw.Ext) > 0 {
		keys := make([]string, 0, len(raw.Ext))
		for k := range raw.Ext {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			writeStr(k)
			writeStr(raw.Ext[k])
		}
	}

	if raw.RefMsg == nil {
		writeBool(false)
	} else {
		writeBool(true)
		writeStr(raw.RefMsg.ServerID)
		writeStr(raw.RefMsg.Content)
		writeStr(raw.RefMsg.Nickname)
		writeStr(raw.RefMsg.SecUID)
		writeStr(raw.RefMsg.RefMsgContent)
	}

	writeU64(uint64(len(raw.Properties)))
	if len(raw.Properties) > 0 {
		pKeys := make([]string, 0, len(raw.Properties))
		for k := range raw.Properties {
			pKeys = append(pKeys, k)
		}
		slices.Sort(pKeys)
		for _, k := range pKeys {
			writeStr(k)
			items := slices.Clone(raw.Properties[k])
			slices.SortFunc(items, func(a, b douyin.PropertyItem) int {
				if c := cmp.Compare(a.UID, b.UID); c != 0 {
					return c
				}
				if c := cmp.Compare(a.IdempotentID, b.IdempotentID); c != 0 {
					return c
				}
				if c := cmp.Compare(a.CreateTime, b.CreateTime); c != 0 {
					return c
				}
				return cmp.Compare(a.Value, b.Value)
			})
			writeU64(uint64(len(items)))
			for _, it := range items {
				writeU64(uint64(it.UID))
				writeU64(uint64(it.CreateTime))
				writeStr(it.IdempotentID)
				writeStr(it.Value)
			}
		}
	}

	var out [32]byte
	_ = sumInto(h, out[:0])
	return out
}

func sumInto(h hash.Hash, dst []byte) []byte {
	return h.Sum(dst)
}

func (e *Engine) hasCommittedFingerprint(convID, serverID string, fp [32]byte) bool {
	if convID == "" || serverID == "" {
		return false
	}
	e.fpMu.Lock()
	defer e.fpMu.Unlock()
	byMsg := e.committedFPs[convID]
	if byMsg == nil {
		return false
	}
	got, ok := byMsg[serverID]
	return ok && got == fp
}

// recordCommittedFingerprints updates the committed fingerprint cache strictly AFTER the DB
// transaction has committed: registers items whose media persisted cleanly, and evicts any
// serverID in evictIDs (messages committed with mediaOK == false) so stale earlier fingerprints
// never block self-healing on a subsequent rescan.
func (e *Engine) recordCommittedFingerprints(convID string, items []committedFPItem, evictIDs []string) {
	if convID == "" || (len(items) == 0 && len(evictIDs) == 0) {
		return
	}
	var evictSet map[string]struct{}
	if len(evictIDs) > 0 {
		evictSet = make(map[string]struct{}, len(evictIDs))
		for _, id := range evictIDs {
			if id != "" {
				evictSet[id] = struct{}{}
			}
		}
	}
	if len(items) > maxCommittedFingerprints {
		items = items[len(items)-maxCommittedFingerprints:]
	}
	e.fpMu.Lock()
	defer e.fpMu.Unlock()
	if len(items) > 0 {
		if e.committedFPs == nil || e.fpCount+len(items) > maxCommittedFingerprints {
			e.committedFPs = make(map[string]map[string][32]byte)
			e.fpCount = 0
		}
		byMsg := e.committedFPs[convID]
		if byMsg == nil {
			byMsg = make(map[string][32]byte, len(items))
			e.committedFPs[convID] = byMsg
		}
		for _, it := range items {
			if it.serverID == "" {
				continue
			}
			if _, evicted := evictSet[it.serverID]; evicted {
				continue
			}
			if _, exists := byMsg[it.serverID]; !exists {
				if e.fpCount >= maxCommittedFingerprints {
					break
				}
				e.fpCount++
			}
			byMsg[it.serverID] = it.fp
		}
	}
	if len(evictSet) > 0 && e.committedFPs != nil {
		if byMsg := e.committedFPs[convID]; byMsg != nil {
			for id := range evictSet {
				if _, exists := byMsg[id]; exists {
					delete(byMsg, id)
					if e.fpCount > 0 {
						e.fpCount--
					}
				}
			}
		}
	}
}

// ResetMessageFingerprintCache clears the in-process committed message fingerprint cache.
func (e *Engine) ResetMessageFingerprintCache() {
	e.fpMu.Lock()
	e.committedFPs = make(map[string]map[string][32]byte)
	e.fpCount = 0
	e.fpMu.Unlock()
}
