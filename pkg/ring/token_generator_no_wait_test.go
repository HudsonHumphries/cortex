package ring

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNewTokenGenerator(t *testing.T) {
	require.IsType(t, &RandomTokenGenerator{}, newTokenGenerator("", false))
	require.IsType(t, &RandomTokenGenerator{}, newTokenGenerator("random", false))

	stock, ok := newTokenGenerator("Minimize-Spread", false).(*MinimizeSpreadTokenGenerator)
	require.True(t, ok)
	require.False(t, stock.noWait)

	noWait, ok := newTokenGenerator("minimize-spread-no-wait", false).(*MinimizeSpreadTokenGenerator)
	require.True(t, ok)
	require.True(t, noWait.noWait)
	require.False(t, noWait.orderByInstanceID)

	byInstanceID, ok := newTokenGenerator("minimize-spread-no-wait", true).(*MinimizeSpreadTokenGenerator)
	require.True(t, ok)
	require.True(t, byInstanceID.noWait)
	require.True(t, byInstanceID.orderByInstanceID)

	cfg := LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: "minimize-spread-no-wait"}
	require.NoError(t, cfg.Validate())
}

func TestLifecyclerConfig_ValidateTokensGeneratorOrderByInstanceID(t *testing.T) {
	cfg := LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: "Minimize-Spread-No-Wait", TokensGeneratorOrderByInstanceID: true, ID: "ingester-zone-a-12"}
	require.NoError(t, cfg.Validate())

	// Without the option, the instance ID needs no ordinal.
	cfg = LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: "minimize-spread-no-wait", ID: "ingester"}
	require.NoError(t, cfg.Validate())

	for _, strategy := range []string{"", "random", "minimize-spread"} {
		cfg = LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: strategy, TokensGeneratorOrderByInstanceID: true, ID: "ingester-zone-a-12"}
		require.ErrorIs(t, cfg.Validate(), errOrderByInstanceIDNeedsNoWait, strategy)
	}

	for _, id := range []string{"ingester", "ingester-zone-a", "ingester-zone-a-012", "ingester12"} {
		cfg = LifecyclerConfig{NumTokens: 1, TokensGeneratorStrategy: "minimize-spread-no-wait", TokensGeneratorOrderByInstanceID: true, ID: id}
		require.ErrorContains(t, cfg.Validate(), "does not end in", id)
	}
}

// noWaitTestRing returns a ring with perZone instances in each zone, joined one at a time, and the
// instances of a batch of batchPerZone instances per zone that registered and have no tokens yet.
// The ring is the same in every run, because the no-wait generator seeds its random tokens from the ID.
func noWaitTestRing(zones []string, perZone, batchPerZone, numTokens int) (*Desc, []string) {
	d := NewDesc()
	g := NewMinimizeSpreadNoWaitTokenGenerator(false)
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
	require.Len(t, NewMinimizeSpreadNoWaitTokenGenerator(false).GenerateTokens(d, last, zone, numTokens, false, false), numTokens)
}

func TestMinimizeSpreadNoWaitTokenGenerator_SameTokensInAnyOrder(t *testing.T) {
	zones := []string{"zone-a", "zone-b", "zone-c"}
	const numTokens = 512
	start, batch := noWaitTestRing(zones, 10, 6, numTokens)
	g := NewMinimizeSpreadNoWaitTokenGenerator(false)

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
