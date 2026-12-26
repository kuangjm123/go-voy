package routes

import (
	"math"
	"sort"
	"sync"
	"time"
)

const (
	priceEpsilon   = 1e-6
	paceBandFactor = 0.9
	lapsingMin     = 0.1
)

// Stateful tables for Rotate and Drain/PaceDrain.
var (
	turnMu sync.Mutex
	turns  = make(map[string]int)

	drainMu sync.Mutex
	drains  = make(map[string]drainLock)
)

type drainLock struct {
	key  string
	past map[string]bool
}

func init() {
	Register(Strategy{
		Name:        "smart",
		Label:       "智能均衡 (Smart)",
		Description: "按配额充裕度、最快重置/过期时间、余额与优先渠道综合排序，时间按小时截断防抖",
		Order:       orderSmart,
		ByPlan:      true,
	}, "default", "auto")

	Register(Strategy{
		Name:        "pace",
		Label:       "周配额速率优先 (Pace)",
		Description: "优先消耗剩余周配额/剩余小时数最高的席位，采用 10% 分带防止频繁切号",
		Order:       orderPace,
		ByUse:       true,
		ByPlan:      true,
	})

	Register(Strategy{
		Name:        "drain",
		Label:       "单号耗尽保缓存 (Drain)",
		Description: "锁定当前席位直到额度耗尽再切下一个，最大化 Prompt Cache 命中率",
		Order:       orderDrain,
	})

	Register(Strategy{
		Name:        "pace_drain",
		Label:       "速率锁定耗尽 (PaceDrain)",
		Description: "用 Pace 选出最易浪费的席位并按 Drain 锁定耗尽，兼顾配额利用与缓存",
		Order:       orderPaceDrain,
		ByUse:       true,
		ByPlan:      true,
	}, "pacedrain")

	Register(Strategy{
		Name:        "least_used",
		Label:       "最低已用优先 (LeastUsed)",
		Description: "优先待试探席位与低用量订阅，避免无配额比例的按量 Key 排在订阅前",
		Order:       orderLeastUsed,
		ByUse:       true,
		ByPlan:      true,
	}, "leastused")

	Register(Strategy{
		Name:        "rotate",
		Label:       "循环轮询 (Rotate)",
		Description: "每次请求起点顺延一位循环分摊",
		Order:       orderRotate,
	}, "round_robin", "rr")

	Register(Strategy{
		Name:        "weighted",
		Label:       "平滑加权轮询 (Weighted)",
		Description: "NGINX 平滑加权轮询 (SWRR)，支持 0.1 小数权重与亲和权重补偿",
		Order:       orderWeighted,
		Exact:       true,
	}, "swrr")

	Register(Strategy{
		Name:        "fastest",
		Label:       "最快响应优先 (Fastest)",
		Description: "基于衰减 TTFT+Upload+200tok 耗时估算与 1.1x 分带，每 5 次请求探测冷节点",
		Order:       orderFastest,
		BySpeed:     true,
	})

	Register(Strategy{
		Name:        "cheapest",
		Label:       "最低成本优先 (Cheapest)",
		Description: "实时计算含峰谷/中转倍率的综合单价，同价再比缓存读取价",
		Order:       orderCheapest,
		ByPrice:     true,
		ByFree:      true,
	})

	Register(Strategy{
		Name:        "free_first",
		Label:       "免费优先 (FreeFirst)",
		Description: "免费渠道优先并保持原序，不因免费余量降级",
		Order:       orderFreeFirst,
		ByFree:      true,
	}, "freefirst")

	Register(Strategy{
		Name:        "free_expiring",
		Label:       "免费临期优先 (FreeExpiring)",
		Description: "有余量免费席位按最早过期时间优先，其次按 Smart 调度付费席位",
		Order:       orderFreeExpiring,
		ByFree:      true,
		ByPlan:      true,
	}, "freeexpiring")

	Register(Strategy{
		Name:        "free_cheapest",
		Label:       "免费+最便宜 (FreeCheapest)",
		Description: "免费临期优先，付费桶按实时价格与过期时间排序",
		Order:       orderFreeCheapest,
		ByFree:      true,
		ByPrice:     true,
		ByPlan:      true,
	}, "freecheapest")

	Register(Strategy{
		Name:        "small_first",
		Label:       "小窗口优先 (SmallFirst)",
		Description: "在满足请求长度的成员中按上下文窗口升序，把大窗口留给长对话",
		Order:       orderSmallFirst,
		ByWindow:    true,
		ByPlan:      true,
	}, "smallfirst")

	Register(Strategy{
		Name:        "ordered",
		Label:       "严格顺序 (Ordered)",
		Description: "严格按成员列表顺序依次尝试",
		Order:       orderIdentity,
		Exact:       true,
	})

	Register(Strategy{
		Name:        "manual",
		Label:       "手动单选 (Manual)",
		Description: "仅暴露手动选定的单一成员并暂停自动规则",
		Order:       orderIdentity,
		Exact:       true,
	})
}

func orderIdentity(_ string, seats []Seat) []int {
	return identityOrder(len(seats))
}

// ---------- Tier helpers ----------

// seatTier returns 0=fine, 1=low, 2=spent.
func seatTier(s Seat) int {
	if s.Spent && !s.Trial && !s.First {
		return 2
	}
	if s.Known && s.Used >= SpentShare && !s.Trial && !s.First {
		return 2
	}
	if s.Known && s.Used >= LowShare && !s.WeekLow && !s.First && !s.Trial {
		return 1
	}
	return 0
}

func isSpentSeat(s Seat) bool {
	return seatTier(s) == 2
}

// truncHour truncates non-zero timestamps to hour granularity to avoid
// cache-busting seat flips over a few minutes' difference.
func truncHour(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC().Truncate(time.Hour)
}

// compareTimeEarlier compares two hour-truncated timestamps where non-zero
// earlier time wins (-1), equal/both-zero returns 0, later/zero loses (+1).
func compareTimeEarlier(a, b time.Time) int {
	ta := truncHour(a)
	tb := truncHour(b)
	switch {
	case ta.IsZero() && tb.IsZero():
		return 0
	case ta.IsZero():
		return 1
	case tb.IsZero():
		return -1
	case ta.Before(tb):
		return -1
	case tb.Before(ta):
		return 1
	default:
		return 0
	}
}

func compareSoon(a, b Seat) int {
	sa := a.Soon
	if a.Unreached > 0 {
		if a.Unreached >= len(sa) {
			sa = nil
		} else {
			sa = sa[a.Unreached:]
		}
	}
	sb := b.Soon
	if b.Unreached > 0 {
		if b.Unreached >= len(sb) {
			sb = nil
		} else {
			sb = sb[b.Unreached:]
		}
	}
	maxLen := len(sa)
	if len(sb) > maxLen {
		maxLen = len(sb)
	}
	for i := 0; i < maxLen; i++ {
		var ta, tb time.Time
		if i < len(sa) {
			ta = sa[i]
		}
		if i < len(sb) {
			tb = sb[i]
		}
		if cmp := compareTimeEarlier(ta, tb); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func compareBalanceDesc(a, b Seat) int {
	if a.LeftIn == "" || b.LeftIn == "" || a.LeftIn != b.LeftIn {
		return 0
	}
	if math.Abs(a.Left-b.Left) <= priceEpsilon {
		return 0
	}
	if a.Left > b.Left {
		return -1
	}
	return 1
}

func earliestExpiry(s Seat) time.Time {
	switch {
	case s.Lost.IsZero():
		return s.Lapse
	case s.Lapse.IsZero():
		return s.Lost
	case s.Lost.Before(s.Lapse):
		return s.Lost
	default:
		return s.Lapse
	}
}

// leadFirst stably moves non-spent seats with Lead=true ahead of non-Lead seats.
func leadFirst(order []int, seats []Seat) []int {
	var leads, rest []int
	for _, idx := range order {
		if seats[idx].Lead && !isSpentSeat(seats[idx]) {
			leads = append(leads, idx)
		} else {
			rest = append(rest, idx)
		}
	}
	if len(leads) == 0 || len(rest) == 0 {
		return order
	}
	out := make([]int, 0, len(order))
	out = append(out, leads...)
	out = append(out, rest...)
	return out
}

// ---------- Smart ----------

func orderSmart(_ string, seats []Seat) []int {
	order := identityOrder(len(seats))
	sort.SliceStable(order, func(i, j int) bool {
		a, b := seats[order[i]], seats[order[j]]
		ta, tb := seatTier(a), seatTier(b)
		if ta != tb {
			return ta < tb
		}
		if ta == 0 { // fine tier
			if a.Learns != b.Learns {
				return a.Learns
			}
			if cmp := compareSoon(a, b); cmp != 0 {
				return cmp < 0
			}
			if cmp := compareTimeEarlier(a.Lapse, b.Lapse); cmp != 0 {
				return cmp < 0
			}
			if cmp := compareBalanceDesc(a, b); cmp != 0 {
				return cmp < 0
			}
		} else if ta == 1 { // low tier
			if a.Known && b.Known && math.Abs(a.Used-b.Used) > priceEpsilon {
				return a.Used < b.Used
			}
		}
		return false
	})
	return leadFirst(order, seats)
}

// ---------- Pace (10% banding) ----------

func orderPace(_ string, seats []Seat) []int {
	var fine, low, spent []int
	for i, s := range seats {
		switch seatTier(s) {
		case 0:
			fine = append(fine, i)
		case 1:
			low = append(low, i)
		default:
			spent = append(spent, i)
		}
	}

	// Sort fine descending by Pace first, then partition into 10% bands (0.9 * bandTop)
	// so transitivity is strictly maintained.
	sort.SliceStable(fine, func(i, j int) bool {
		a, b := seats[fine[i]], seats[fine[j]]
		if a.Learns != b.Learns {
			return a.Learns
		}
		return a.Pace > b.Pace
	})

	bandedFine := make([]int, 0, len(fine))
	for i := 0; i < len(fine); {
		if seats[fine[i]].Learns {
			bandedFine = append(bandedFine, fine[i])
			i++
			continue
		}
		topPace := seats[fine[i]].Pace
		minPace := topPace * paceBandFactor
		j := i + 1
		for j < len(fine) && !seats[fine[j]].Learns {
			if topPace <= 0 {
				if seats[fine[j]].Pace > 0 {
					break
				}
			} else if seats[fine[j]].Pace < minPace {
				break
			}
			j++
		}
		band := append([]int(nil), fine[i:j]...)
		sort.SliceStable(band, func(aIdx, bIdx int) bool {
			a, b := seats[band[aIdx]], seats[band[bIdx]]
			if cmp := compareBalanceDesc(a, b); cmp != 0 {
				return cmp < 0
			}
			if math.Abs(a.Tokens-b.Tokens) > priceEpsilon {
				return a.Tokens < b.Tokens
			}
			return band[aIdx] < band[bIdx]
		})
		bandedFine = append(bandedFine, band...)
		i = j
	}

	sort.SliceStable(low, func(i, j int) bool {
		return seats[low[i]].Used < seats[low[j]].Used
	})

	out := make([]int, 0, len(seats))
	out = append(out, bandedFine...)
	out = append(out, low...)
	out = append(out, spent...)
	return leadFirst(out, seats)
}

// ---------- Drain & PaceDrain ----------

// Drained marks key as exhausted in pool's Drain/PaceDrain state so the next
// selection advances to the next seat and does not bounce back on quota refresh.
func Drained(pool, key string) {
	if key == "" || IsPeek(pool) {
		return
	}
	rawPool := Unpeek(pool)
	drainMu.Lock()
	defer drainMu.Unlock()
	lk := drains[rawPool]
	if lk.past == nil {
		lk.past = make(map[string]bool)
	}
	lk.past[key] = true
	if lk.key == key {
		lk.key = ""
	}
	drains[rawPool] = lk
}

// ResetDrains clears all Drain/PaceDrain state (primarily for tests).
func ResetDrains() {
	drainMu.Lock()
	drains = make(map[string]drainLock)
	drainMu.Unlock()
}

func isDrainExhausted(s Seat) bool {
	return s.Spent || (s.Known && s.Used >= SpentShare && !s.Trial && !s.First)
}

func orderDrain(pool string, seats []Seat) []int {
	return orderDrainWith(pool, seats, nil, false)
}

func orderPaceDrain(pool string, seats []Seat) []int {
	return orderDrainWith(pool, seats, orderPace, true)
}

func orderDrainWith(pool string, seats []Seat, picker func(string, []Seat) []int, switchOnRest bool) []int {
	n := len(seats)
	if n <= 1 {
		return identityOrder(n)
	}
	peeking := IsPeek(pool)
	rawPool := Unpeek(pool)

	baseOrder := identityOrder(n)
	if picker != nil {
		baseOrder = picker(pool, seats)
	}

	drainMu.Lock()
	lk := drains[rawPool]
	curKey := lk.key
	past := make(map[string]bool, len(lk.past))
	for k, v := range lk.past {
		past[k] = v
	}

	// Find current locked seat if still present & usable.
	lockedIdx := -1
	if curKey != "" {
		for _, idx := range baseOrder {
			if seatKey(seats[idx], idx) == curKey {
				if isDrainExhausted(seats[idx]) || (switchOnRest && seats[idx].Resting) {
					if isDrainExhausted(seats[idx]) {
						past[curKey] = true
					}
					curKey = ""
				} else {
					lockedIdx = idx
				}
				break
			}
		}
		if lockedIdx < 0 {
			curKey = ""
		}
	}

	// Choose next lock if none active.
	if lockedIdx < 0 {
		// First pass: skip seats already drained in this cycle and non-usable seats.
		for _, idx := range baseOrder {
			k := seatKey(seats[idx], idx)
			if past[k] || isDrainExhausted(seats[idx]) || (switchOnRest && seats[idx].Resting) {
				continue
			}
			lockedIdx = idx
			curKey = k
			break
		}
		// Second pass: if all were drained previously, start a fresh cycle.
		if lockedIdx < 0 {
			past = make(map[string]bool)
			for _, idx := range baseOrder {
				if isDrainExhausted(seats[idx]) || (switchOnRest && seats[idx].Resting) {
					continue
				}
				lockedIdx = idx
				curKey = seatKey(seats[idx], idx)
				break
			}
		}
	}

	if !peeking {
		drains[rawPool] = drainLock{key: curKey, past: past}
	}
	drainMu.Unlock()

	if lockedIdx < 0 {
		return baseOrder
	}
	out := make([]int, 0, n)
	out = append(out, lockedIdx)
	for _, idx := range baseOrder {
		if idx != lockedIdx {
			out = append(out, idx)
		}
	}
	return out
}

// ---------- LeastUsed ----------

func leastUsedBucket(s Seat) int {
	if s.Learns && !isSpentSeat(s) {
		return 0
	}
	t := seatTier(s)
	if t == 2 {
		return 4 // spent
	}
	if t == 1 {
		return 3 // low
	}
	if s.Known {
		return 1 // known quota with headroom
	}
	return 2 // unknown quota (pay-as-you-go API key / wallet)
}

func orderLeastUsed(_ string, seats []Seat) []int {
	order := identityOrder(len(seats))
	sort.SliceStable(order, func(i, j int) bool {
		a, b := seats[order[i]], seats[order[j]]
		ba, bb := leastUsedBucket(a), leastUsedBucket(b)
		if ba != bb {
			return ba < bb
		}
		aLap := a.Lapsing >= lapsingMin
		bLap := b.Lapsing >= lapsingMin
		if aLap != bLap {
			return aLap
		}
		if aLap && bLap && math.Abs(a.Lapsing-b.Lapsing) > priceEpsilon {
			return a.Lapsing > b.Lapsing
		}
		if a.Known && b.Known && math.Abs(a.Used-b.Used) > priceEpsilon {
			return a.Used < b.Used
		}
		if cmp := compareBalanceDesc(a, b); cmp != 0 {
			return cmp < 0
		}
		if math.Abs(a.Tokens-b.Tokens) > priceEpsilon {
			return a.Tokens < b.Tokens
		}
		return false
	})
	return order
}

// ---------- Rotate ----------

func orderRotate(pool string, seats []Seat) []int {
	n := len(seats)
	if n <= 1 {
		return identityOrder(n)
	}
	peeking := IsPeek(pool)
	rawPool := Unpeek(pool)

	turnMu.Lock()
	offset := turns[rawPool]
	if !peeking {
		turns[rawPool] = offset + 1
	}
	turnMu.Unlock()

	start := offset % n
	if start < 0 {
		start += n
	}
	out := make([]int, n)
	for i := 0; i < n; i++ {
		out[i] = (start + i) % n
	}
	return out
}

// ResetTurns clears all Rotate counters (primarily for tests).
func ResetTurns() {
	turnMu.Lock()
	turns = make(map[string]int)
	turnMu.Unlock()
}

// ---------- Cheapest ----------

func samePricingUnit(seats []Seat) bool {
	unit := ""
	for _, s := range seats {
		if !s.Priced || s.Free {
			continue
		}
		u := s.Unit
		if u == "" {
			u = "token"
		}
		if unit == "" {
			unit = u
		} else if unit != u {
			return false
		}
	}
	return true
}

func orderCheapest(_ string, seats []Seat) []int {
	order := identityOrder(len(seats))
	if !samePricingUnit(seats) {
		// Cross-unit media guard: free -> paid (original order) -> unknown price
		sort.SliceStable(order, func(i, j int) bool {
			a, b := seats[order[i]], seats[order[j]]
			bucket := func(s Seat) int {
				if s.Free || (s.Priced && s.Cost <= priceEpsilon) {
					return 0
				}
				if s.Priced {
					return 1
				}
				return 2
			}
			return bucket(a) < bucket(b)
		})
		return order
	}

	sort.SliceStable(order, func(i, j int) bool {
		a, b := seats[order[i]], seats[order[j]]
		aKnown := a.Priced || a.Free
		bKnown := b.Priced || b.Free
		if aKnown != bKnown {
			return aKnown
		}
		if !aKnown {
			return false
		}
		costA, costB := a.Cost, b.Cost
		if a.Free {
			costA = 0
		}
		if b.Free {
			costB = 0
		}
		if math.Abs(costA-costB) > priceEpsilon {
			return costA < costB
		}
		if math.Abs(a.CacheCost-b.CacheCost) > priceEpsilon {
			return a.CacheCost < b.CacheCost
		}
		return false
	})
	return order
}

// ---------- FreeFirst / FreeExpiring / FreeCheapest ----------

func orderFreeFirst(_ string, seats []Seat) []int {
	order := identityOrder(len(seats))
	sort.SliceStable(order, func(i, j int) bool {
		a, b := seats[order[i]], seats[order[j]]
		if a.Free != b.Free {
			return a.Free
		}
		return false
	})
	return order
}

func orderFreeExpiring(pool string, seats []Seat) []int {
	return orderFreeHybrid(pool, seats, false)
}

func orderFreeCheapest(pool string, seats []Seat) []int {
	return orderFreeHybrid(pool, seats, true)
}

func orderFreeHybrid(pool string, seats []Seat, cheapestPaid bool) []int {
	var freeAvail, paidAvail, spent []int
	for i, s := range seats {
		if isSpentSeat(s) {
			spent = append(spent, i)
		} else if s.Free || s.FreePlan {
			freeAvail = append(freeAvail, i)
		} else {
			paidAvail = append(paidAvail, i)
		}
	}

	sort.SliceStable(freeAvail, func(i, j int) bool {
		ea := earliestExpiry(seats[freeAvail[i]])
		eb := earliestExpiry(seats[freeAvail[j]])
		if cmp := compareTimeEarlier(ea, eb); cmp != 0 {
			return cmp < 0
		}
		return false
	})

	if len(paidAvail) > 1 {
		subSeats := make([]Seat, len(paidAvail))
		for i, origIdx := range paidAvail {
			subSeats[i] = seats[origIdx]
		}
		var subOrder []int
		if cheapestPaid {
			subOrder = orderCheapest(pool, subSeats)
			// Secondary tiebreak on earliest expiry for identical prices.
			sort.SliceStable(subOrder, func(i, j int) bool {
				a, b := subSeats[subOrder[i]], subSeats[subOrder[j]]
				aKnown := a.Priced || a.Free
				bKnown := b.Priced || b.Free
				if aKnown && bKnown && math.Abs(a.Cost-b.Cost) <= priceEpsilon {
					if cmp := compareTimeEarlier(earliestExpiry(a), earliestExpiry(b)); cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
		} else {
			subOrder = orderSmart(pool, subSeats)
		}
		reordered := make([]int, len(paidAvail))
		for i, subIdx := range subOrder {
			reordered[i] = paidAvail[subIdx]
		}
		paidAvail = reordered
	}

	out := make([]int, 0, len(seats))
	out = append(out, freeAvail...)
	out = append(out, paidAvail...)
	out = append(out, spent...)
	return out
}

// ---------- SmallFirst ----------

func orderSmallFirst(pool string, seats []Seat) []int {
	order := orderSmart(pool, seats)
	sort.SliceStable(order, func(i, j int) bool {
		a, b := seats[order[i]], seats[order[j]]
		ta, tb := seatTier(a), seatTier(b)
		if ta != tb {
			return ta < tb
		}
		aKnown := a.Window > 0
		bKnown := b.Window > 0
		if aKnown != bKnown {
			return aKnown
		}
		if aKnown && bKnown && a.Window != b.Window {
			return a.Window < b.Window
		}
		return false
	})
	return order
}
