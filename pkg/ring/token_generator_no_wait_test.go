package ring

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNewTokenGenerator(t *testing.T) {
	require.IsType(t, &RandomTokenGenerator{}, newTokenGenerator(""))
	require.IsType(t, &RandomTokenGenerator{}, newTokenGenerator("random"))

	stock, ok := newTokenGenerator("Minimize-Spread").(*MinimizeSpreadTokenGenerator)
	require.True(t, ok)
	require.False(t, stock.noWait)

	noWait, ok := newTokenGenerator("minimize-spread-no-wait").(*MinimizeSpreadTokenGenerator)
	require.True(t, ok)
	require.True(t, noWait.noWait)

	cfg := LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: "minimize-spread-no-wait"}
	require.NoError(t, cfg.Validate())
}

// noWaitTestRing returns a ring with perZone instances in each zone, joined one at a time, and the
// instances of a batch of batchPerZone instances per zone that registered and have no tokens yet.
// The ring is the same in every run, because the no-wait generator seeds its random tokens from the ID.
func noWaitTestRing(zones []string, perZone, batchPerZone, numTokens int) (*Desc, []string) {
	d := NewDesc()
	g := NewMinimizeSpreadNoWaitTokenGenerator()
	registered := time.Unix(1_700_000_000, 0)
	for i := range perZone {
		for _, zone := range zones {
			id := fmt.Sprintf("old-%s-%d", zone, i)
			registered = registered.Add(time.Second)
			d.AddIngester(id, id, zone, []uint32{}, ACTIVE, registered)
			d.AddIngester(id, id, zone, g.GenerateTokens(d, id, zone, numTokens, true, false), ACTIVE, registered)
		}
	}

	batch := make([]string, 0, batchPerZone*len(zones))
	for i := range batchPerZone {
		for _, zone := range zones {
			id := fmt.Sprintf("new-%s-%d", zone, i)
			// Two instances of a zone share a registration time, so the ID has to break the tie.
			registered = registered.Add(time.Duration(i%2) * time.Second)
			d.AddIngester(id, id, zone, []uint32{}, PENDING, registered)
			batch = append(batch, id)
		}
	}
	return d, batch
}

func copyRing(d *Desc) *Desc {
	c := NewDesc()
	for id, instance := range d.Ingesters {
		c.Ingesters[id] = instance
	}
	return c
}

func TestMinimizeSpreadNoWaitTokenGenerator_DoesNotWait(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens = 64
	d, batch := noWaitTestRing(zones, 5, 3, numTokens)
	last := batch[len(batch)-1]
	zone := d.Ingesters[last].Zone

	// The default strategy asks the last instance of the queue to wait.
	require.Empty(t, NewMinimizeSpreadTokenGenerator().GenerateTokens(d, last, zone, numTokens, false, false))
	require.Len(t, NewMinimizeSpreadNoWaitTokenGenerator().GenerateTokens(d, last, zone, numTokens, false, false), numTokens)
}

func TestMinimizeSpreadNoWaitTokenGenerator_SameTokensInAnyOrder(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens = 512
	start, batch := noWaitTestRing(zones, 10, 6, numTokens)
	g := NewMinimizeSpreadNoWaitTokenGenerator()

	join := func(order []int) map[string][]uint32 {
		d := copyRing(start)
		tokens := map[string][]uint32{}
		for _, n := range order {
			id := batch[n]
			instance := d.Ingesters[id]
			instance.Tokens = g.GenerateTokens(d, id, instance.Zone, numTokens, false, false)
			require.Len(t, instance.Tokens, numTokens)
			instance.State = ACTIVE
			d.Ingesters[id] = instance
			tokens[id] = instance.Tokens
		}

		owners := map[uint32]string{}
		for id, instance := range d.Ingesters {
			for _, token := range instance.Tokens {
				other, dup := owners[token]
				require.False(t, dup, "token %d belongs to %s and %s", token, other, id)
				owners[token] = id
			}
		}
		assertDistancePerIngester(t, d, 0.05)
		return tokens
	}

	inOrder := make([]int, len(batch))
	for n := range inOrder {
		inOrder[n] = n
	}
	expected := join(inOrder)

	// Each instance reads the ring when some instances in front of it have no tokens yet and some
	// instances behind it already have theirs.
	for seed := range int64(5) {
		require.Equal(t, expected, join(rand.New(rand.NewSource(seed)).Perm(len(batch))), "seed %d", seed)
	}

	reversed := make([]int, len(batch))
	for n := range reversed {
		reversed[n] = len(batch) - 1 - n
	}
	require.Equal(t, expected, join(reversed))
}
