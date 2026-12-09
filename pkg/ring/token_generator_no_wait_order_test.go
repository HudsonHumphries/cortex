package ring

import (
	"cmp"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// orderTestRing returns a ring with old instances per zone that joined one at a time, and a batch of
// new tokenless instances per zone whose registration times are in a random order, so registration
// order differs from the number in the ID. suffix is added to the IDs of the new instances: with a
// suffix that is not a number, the generator cannot read their numbers and uses registration order.
func orderTestRing(zones []string, old, batch, numTokens int, suffix string, seed int64) (*Desc, []string) {
	d := NewDesc()
	g := NewMinimizeSpreadNoWaitTokenGenerator()
	registered := time.Unix(1_700_000_000, 0)
	for i := range old {
		for _, zone := range zones {
			id := fmt.Sprintf("ingester-%s-%d", zone, i)
			registered = registered.Add(time.Second)
			d.AddIngester(id, id, zone, []uint32{}, ACTIVE, registered)
			d.AddIngester(id, id, zone, g.GenerateTokens(d, id, zone, numTokens, true, false), ACTIVE, registered)
		}
	}
	rnd := rand.New(rand.NewSource(seed))
	var ids []string
	for _, zone := range zones {
		perm := rnd.Perm(batch)
		for i := range batch {
			id := fmt.Sprintf("ingester-%s-%d%s", zone, old+i, suffix)
			d.AddIngester(id, id, zone, []uint32{}, PENDING, registered.Add(time.Duration(1+perm[i])*time.Second))
			ids = append(ids, id)
		}
	}
	return d, ids
}

// joinAll lets the instances take their tokens in the given order and fails on a token with two owners.
func joinAll(t *testing.T, d *Desc, ids []string, order []int, numTokens int) {
	g := NewMinimizeSpreadNoWaitTokenGenerator()
	for _, n := range order {
		id := ids[n]
		instance := d.Ingesters[id]
		instance.Tokens = g.GenerateTokens(d, id, instance.Zone, numTokens, false, false)
		require.Len(t, instance.Tokens, numTokens, id)
		instance.State = ACTIVE
		d.Ingesters[id] = instance
	}
	owners := map[uint32]string{}
	for id, instance := range d.Ingesters {
		for _, token := range instance.Tokens {
			other, dup := owners[token]
			require.False(t, dup, "token %d belongs to %s and %s", token, other, id)
			owners[token] = id
		}
	}
}

// shares returns each instance's part of its zone's token space, as a multiple of an equal share.
func shares(d *Desc) map[string]float64 {
	byZone := d.getTokensByZone()
	owned := map[string]int64{}
	count := map[string]int{}
	for id, instance := range d.Ingesters {
		count[instance.Zone]++
		zoneTokens := byZone[instance.Zone]
		for _, token := range instance.Tokens {
			i, _ := slices.BinarySearch(zoneTokens, token)
			prev := i - 1
			if prev < 0 {
				prev = len(zoneTokens) - 1
			}
			owned[id] += tokenDistance(zoneTokens[prev], zoneTokens[i])
		}
	}
	out := map[string]float64{}
	for id, instance := range d.Ingesters {
		out[id] = float64(owned[id]) * float64(count[instance.Zone]) / float64(maxTokenValue)
	}
	return out
}

func minMax(s map[string]float64) (float64, float64) {
	lo, hi := 10.0, 0.0
	for _, v := range s {
		lo, hi = min(lo, v), max(hi, v)
	}
	return lo, hi
}

// removeHighest removes the k highest-numbered new instances of each zone, as a StatefulSet scale-down does.
func removeHighest(d *Desc, zones []string, old, batch, k int, suffix string) {
	for _, zone := range zones {
		for i := batch - k; i < batch; i++ {
			delete(d.Ingesters, fmt.Sprintf("ingester-%s-%d%s", zone, old+i, suffix))
		}
	}
}

func TestMinimizeSpreadNoWaitTokenGenerator_PodNumberOrderKeepsBalanceAfterScaleDown(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens, old, batch, removed = 512, 20, 12, 6
	for seed := range int64(3) {
		var hiByOrder, hiByRegistration float64
		for _, suffix := range []string{"", "-p"} {
			d, ids := orderTestRing(zones, old, batch, numTokens, suffix, seed)
			joinAll(t, d, ids, rand.New(rand.NewSource(seed+100)).Perm(len(ids)), numTokens)
			lo, hi := minMax(shares(d))
			removeHighest(d, zones, old, batch, removed, suffix)
			loAfter, hiAfter := minMax(shares(d))
			t.Logf("seed %d suffix %q: after the join %.4f to %.4f, after the scale-down %.4f to %.4f", seed, suffix, lo, hi, loAfter, hiAfter)
			if suffix == "" {
				hiByOrder = hiAfter
			} else {
				hiByRegistration = hiAfter
			}
		}
		require.Less(t, hiByOrder, 1.02, "seed %d", seed)
		require.Less(t, hiByOrder, hiByRegistration, "seed %d", seed)
	}
}

func TestMinimizeSpreadNoWaitTokenGenerator_PodNumberOrderSameTokensInAnyOrder(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens, old, batch = 512, 10, 8
	start, ids := orderTestRing(zones, old, batch, numTokens, "", 7)
	var expected map[string][]uint32
	for seed := range int64(5) {
		d := copyRing(start)
		joinAll(t, d, ids, rand.New(rand.NewSource(seed)).Perm(len(ids)), numTokens)
		got := map[string][]uint32{}
		for _, id := range ids {
			got[id] = d.Ingesters[id].Tokens
		}
		if expected == nil {
			expected = got
			continue
		}
		require.Equal(t, expected, got, "seed %d", seed)
	}
}

// A promotion from READONLY to ACTIVE changes an older instance's registration time while the batch
// joins. A promotion less than lateRegistration seconds after the batch's first registration keeps the older
// instance in front of the batch, so the batch gets the same tokens as without the promotion. A later promotion
// makes the older instance late. A deployment that promotes instances only while every pod is ready avoids it.
func TestMinimizeSpreadNoWaitTokenGenerator_JoinOrderPromotionDuringJoin(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens, old, batch = 512, 10, 8
	for _, after := range []int64{30, 600} {
		start, ids := orderTestRing(zones, old, batch, numTokens, "", 3)
		order := rand.New(rand.NewSource(3)).Perm(len(ids))
		first := int64(math.MaxInt64)
		for _, id := range ids {
			first = min(first, start.Ingesters[id].RegisteredTimestamp)
		}

		plain := copyRing(start)
		joinAll(t, plain, ids, order, numTokens)

		promoted := copyRing(start)
		joinAll(t, promoted, ids, order[:len(order)/2], numTokens)
		for _, zone := range zones {
			id := fmt.Sprintf("ingester-%s-%d", zone, old-1)
			instance := promoted.Ingesters[id]
			instance.RegisteredTimestamp = first + after
			promoted.Ingesters[id] = instance
		}
		joinAll(t, promoted, ids, order[len(order)/2:], numTokens)

		same := 0
		for _, id := range ids {
			if slices.Equal(plain.Ingesters[id].Tokens, promoted.Ingesters[id].Tokens) {
				same++
			}
		}
		lo, hi := minMax(shares(promoted))
		t.Logf("promoted %d s after the batch: %d of %d new instances got the same tokens; shares %.4f to %.4f", after, same, len(ids), lo, hi)
		if after < lateRegistration {
			require.Equal(t, len(ids), same)
		}
	}
}

// A lower-numbered instance that registers after higher-numbered instances of its batch took their tokens is
// late. It goes after them and gets an equal share.
func TestMinimizeSpreadNoWaitTokenGenerator_JoinOrderLateInstance(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens, old, batch = 512, 20, 12
	for _, suffix := range []string{"", "-p"} {
		d, ids := orderTestRing(zones, old, batch, numTokens, suffix, 5)
		var late []string
		var early []int
		for n, id := range ids {
			if id == fmt.Sprintf("ingester-%s-%d%s", d.Ingesters[id].Zone, old, suffix) {
				late = append(late, id)
				continue
			}
			early = append(early, n)
		}
		lateDesc := map[string]InstanceDesc{}
		for _, id := range late {
			lateDesc[id] = d.Ingesters[id]
			delete(d.Ingesters, id)
		}
		joinAll(t, d, ids, early, numTokens)
		for _, id := range late {
			instance := lateDesc[id]
			instance.RegisteredTimestamp = time.Unix(1_800_000_000, 0).Unix()
			d.Ingesters[id] = instance
		}
		var lateIdx []int
		for n, id := range ids {
			if slices.Contains(late, id) {
				lateIdx = append(lateIdx, n)
			}
		}
		joinAll(t, d, ids, lateIdx, numTokens)
		lo, hi := minMax(shares(d))
		t.Logf("suffix %q: shares %.4f to %.4f", suffix, lo, hi)
		require.Greater(t, lo, 0.98)
		require.Less(t, hi, 1.02)
	}
}

type timedPod struct {
	id      string
	zone    string
	reg     int64
	compute float64
}

// timedJoin adds one batch per zone. Each pod registers at its registration time and reads the ring and takes
// its tokens 75 to 85 seconds later, when the rows that registered lag seconds earlier are visible and the
// tokens of the pods that took them before. Up to maxHeld pods per zone register 40 to 300 seconds late.
func timedJoin(t *testing.T, zones []string, old, batch int, seed, jitterSeed int64, lag float64, maxHeld int) *Desc {
	start, _ := orderTestRing(zones, old, 0, 512, "", 1)
	base := time.Unix(1_700_000_000, 0).Unix() + int64(len(zones)*old) + 100
	rnd := rand.New(rand.NewSource(seed))
	jitter := rand.New(rand.NewSource(jitterSeed))
	var pods []timedPod
	for _, zone := range zones {
		held := map[int]bool{}
		if maxHeld > 0 {
			for k := 1 + rnd.Intn(maxHeld); len(held) < k; {
				held[rnd.Intn(batch)] = true
			}
			if rnd.Intn(3) == 0 {
				held[batch-1] = true
			}
		}
		for i := range batch {
			reg := base + int64(rnd.Intn(26))
			if held[i] {
				reg = base + 40 + int64(rnd.Intn(261))
			}
			pods = append(pods, timedPod{id: fmt.Sprintf("ingester-%s-%d", zone, old+i), zone: zone, reg: reg})
		}
	}
	for n := range pods {
		pods[n].compute = float64(pods[n].reg) + 75 + jitter.Float64()*10
	}
	sorted := slices.Clone(pods)
	slices.SortFunc(sorted, func(a, b timedPod) int { return cmp.Compare(a.compute, b.compute) })
	tokens := map[string][]uint32{}
	g := NewMinimizeSpreadNoWaitTokenGenerator()
	for _, p := range sorted {
		view := copyRing(start)
		for _, q := range pods {
			if q.id == p.id || float64(q.reg)+lag <= p.compute {
				view.AddIngester(q.id, q.id, q.zone, tokens[q.id], PENDING, time.Unix(q.reg, 0))
			}
		}
		tokens[p.id] = g.GenerateTokens(view, p.id, p.zone, 512, false, false)
	}
	final := copyRing(start)
	for _, q := range pods {
		final.AddIngester(q.id, q.id, q.zone, tokens[q.id], ACTIVE, time.Unix(q.reg, 0))
	}
	owners := map[uint32]string{}
	for id, instance := range final.Ingesters {
		for _, token := range instance.Tokens {
			other, dup := owners[token]
			require.False(t, dup, "token %d belongs to %s and %s", token, other, id)
			owners[token] = id
		}
	}
	return final
}

// With pods held back by 40 to 300 seconds, every pod gets an equal share, and the tokens do not depend on when
// each pod reads the ring. Without held-back pods, a scale-down of the higher half keeps the balance.
func TestMinimizeSpreadNoWaitTokenGenerator_JoinOrderWithHeldBackPods(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const old, batch = 20, 12
	for seed := range int64(6) {
		a := timedJoin(t, zones, old, batch, seed, seed+1000, 1, 3)
		b := timedJoin(t, zones, old, batch, seed, seed+2000, 2, 3)
		for id, instance := range a.Ingesters {
			require.Equal(t, instance.Tokens, b.Ingesters[id].Tokens, "seed %d %s", seed, id)
		}
		lo, hi := minMax(shares(a))
		t.Logf("held back, seed %d: shares %.4f to %.4f", seed, lo, hi)
		require.Greater(t, lo, 0.98, "seed %d", seed)
		require.Less(t, hi, 1.02, "seed %d", seed)
	}
	for seed := range int64(2) {
		d := timedJoin(t, zones, old, batch, seed, seed+1000, 1, 0)
		removeHighest(d, zones, old, batch, batch/2, "")
		lo, hi := minMax(shares(d))
		t.Logf("none held back, seed %d: after the scale-down %.4f to %.4f", seed, lo, hi)
		require.Greater(t, lo, 0.98, "seed %d", seed)
		require.Less(t, hi, 1.02, "seed %d", seed)
	}
}
