package routegroup

import (
	"encoding/json"
	"reflect"
	"sort"
	"time"
)

const (
	// MaxHistoryGroups caps the number of tracked groups in Git-style history.
	MaxHistoryGroups = 200
	// MaxVersionsPerGroup caps immutable snapshots retained per group.
	MaxVersionsPerGroup = 50
)

// GroupVersion is one immutable historical snapshot of a RouteGroup.
type GroupVersion struct {
	GroupID   string    `json:"group_id"`
	Version   int64     `json:"version"`
	Actor     string    `json:"actor,omitempty"`
	Summary   string    `json:"summary,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	Snapshot  Group     `json:"snapshot"`
}

// FieldDiff represents one human-readable field change between two Group versions.
type FieldDiff struct {
	Field string `json:"field"`
	Old   any    `json:"old,omitempty"`
	New   any    `json:"new,omitempty"`
}

// normalizeForVersion strips transient runtime/operational fields so pure toggle/pin
// operations do not pollute Git-style configuration history.
func normalizeForVersion(g Group) Group {
	cp := g.Clone()
	cp.Disabled = false
	cp.Pinned = false
	cp.Pick = ""
	cp.First = ""
	cp.RoutedAt = time.Time{}
	cp.BehindAt = nil
	cp.Matched = nil
	cp.Source = ""
	cp.SourceRef = ""
	cp.Version = 0
	cp.CreatedAt = time.Time{}
	cp.UpdatedAt = time.Time{}
	return cp
}

// SameVersion reports whether two Group definitions are identical after stripping
// transient operational fields (Disabled, Pinned, Pick, First, RoutedAt, BehindAt).
func SameVersion(a, b Group) bool {
	na := normalizeForVersion(a)
	nb := normalizeForVersion(b)
	ba, err1 := json.Marshal(na)
	bb, err2 := json.Marshal(nb)
	if err1 != nil || err2 != nil {
		return reflect.DeepEqual(na, nb)
	}
	return string(ba) == string(bb)
}

// DiffGroup computes sorted top-level field diffs between oldGroup and newGroup.
func DiffGroup(oldGroup, newGroup Group) []FieldDiff {
	oldMap := toJSONMap(normalizeForVersion(oldGroup))
	newMap := toJSONMap(normalizeForVersion(newGroup))

	keySet := make(map[string]struct{}, len(oldMap)+len(newMap))
	for k := range oldMap {
		keySet[k] = struct{}{}
	}
	for k := range newMap {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var diffs []FieldDiff
	for _, k := range keys {
		ov, hasO := oldMap[k]
		nv, hasN := newMap[k]
		if hasO == hasN && reflect.DeepEqual(ov, nv) {
			continue
		}
		diffs = append(diffs, FieldDiff{
			Field: k,
			Old:   ov,
			New:   nv,
		})
	}
	return diffs
}

func toJSONMap(g Group) map[string]any {
	b, err := json.Marshal(g)
	if err != nil {
		return nil
	}
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}
