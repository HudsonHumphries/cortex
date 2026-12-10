package ring

import (
	"container/heap"
	"hash/fnv"
	"maps"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	maxTokenValue = math.MaxUint32

	minimizeSpreadTokenStrategy       = "minimize-spread"
	minimizeSpreadNoWaitTokenStrategy = "minimize-spread-no-wait"
	randomTokenStrategy               = "random"
)

var (
	supportedTokenStrategy = []string{strings.ToLower(randomTokenStrategy), strings.ToLower(minimizeSpreadTokenStrategy), strings.ToLower(minimizeSpreadNoWaitTokenStrategy)}
)

// newTokenGenerator returns the token generator of the strategy. An unknown strategy gives random tokens.
// orderByInstanceID only applies to the minimize-spread-no-wait strategy.
func newTokenGenerator(strategy string, orderByInstanceID bool) TokenGenerator {
	switch strings.ToLower(strategy) {
	case minimizeSpreadTokenStrategy:
		return NewMinimizeSpreadTokenGenerator()
	case minimizeSpreadNoWaitTokenStrategy:
		return NewMinimizeSpreadNoWaitTokenGenerator(orderByInstanceID)
	}
	return NewRandomTokenGenerator()
}

type TokenGenerator interface {
	// GenerateTokens make numTokens unique random tokens, none of which clash
	// with takenTokens. Generated tokens are sorted.
	// GenerateTokens can return any number of token between 0 and numTokens if force is set to false.
	// If force is set to true, all tokens needs to be generated
	GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32
}

type RandomTokenGenerator struct {
	// seedFromID makes the tokens a function of the instance ID and the tokens in the ring.
	seedFromID bool
}

func NewRandomTokenGenerator() TokenGenerator {
	return &RandomTokenGenerator{}
}

func (g *RandomTokenGenerator) GenerateTokens(ring *Desc, id, _ string, numTokens int, _ bool, _ bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}

	takenTokens := ring.GetTokens()
	seed := time.Now().UnixNano()
	if g.seedFromID {
		h := fnv.New64a()
		_, _ = h.Write([]byte(id))
		seed = int64(h.Sum64())
	}
	r := rand.New(rand.NewSource(seed))

	used := make(map[uint32]bool, len(takenTokens))
	for _, v := range takenTokens {
		used[v] = true
	}

	tokens := make([]uint32, 0, numTokens)
	for i := 0; i < numTokens; {
		candidate := r.Uint32()
		if used[candidate] {
			continue
		}
		used[candidate] = true
		tokens = append(tokens, candidate)
		i++
	}

	// Ensure returned tokens are sorted.
	slices.Sort(tokens)

	return tokens
}

type MinimizeSpreadTokenGenerator struct {
	innerGenerator TokenGenerator

	// noWait lets an instance take its tokens while earlier instances of its zone have none. The
	// instance works out the tokens of those instances first. See NewMinimizeSpreadNoWaitTokenGenerator.
	noWait bool

	// orderByInstanceID makes the instances of a zone take their tokens in the order of the ordinal at
	// the end of their instance ID instead of the order of their registration. See joinOrder.
	orderByInstanceID bool
}

func NewMinimizeSpreadTokenGenerator() TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator: NewRandomTokenGenerator(),
	}
}

// NewMinimizeSpreadNoWaitTokenGenerator returns a minimize spread generator that never asks an instance
// to wait for another one. An instance that takes its first tokens works out the tokens of the instances
// of its zone that registered before it and have none, in the order of their registration, and then
// its own. Every instance works out the same tokens for the same instance, so the result is the one
// that the instances get when they join one after the other.
//
// The result is only correct when all the instances that join together use this generator, and when,
// between the reads of two of them, no instance of the zone is removed from the ring, changes its
// tokens, or changes its registration time. An instance changes its registration time when it goes
// from READONLY to ACTIVE. The KV store must let two instances write their own entries at the same
// time, as DynamoDB does.
//
// With orderByInstanceID, the instances work out the tokens in the order of the ordinal at the end of
// their instance ID instead, so that a scale-down that removes the highest ordinals removes the
// instances that took their tokens last. All the instances that join together must use the same order.
func NewMinimizeSpreadNoWaitTokenGenerator(orderByInstanceID bool) TokenGenerator {
	return &MinimizeSpreadTokenGenerator{
		innerGenerator:    &RandomTokenGenerator{seedFromID: true},
		noWait:            true,
		orderByInstanceID: orderByInstanceID,
	}
}

// GenerateTokens try to place nearly generated tokens on the optimal position given the existing ingesters in the ring.
// In order to do so, order all the existing ingester on the ring based on its ownership (by az), and start to create
// new tokens in order to balance out the ownership amongst all ingesters.
func (g *MinimizeSpreadTokenGenerator) GenerateTokens(ring *Desc, id, zone string, numTokens int, force bool, ignoreReadOnly bool) []uint32 {
	if numTokens <= 0 {
		return []uint32{}
	}

	// With noWait, an instance that takes its first tokens places them against the instances that
	// registered before it only. Its tokens are then the same whenever it reads the ring, also when an
	// instance behind it wrote first. The tokens of the later instances still count as used.
	var me InstanceDesc
	first := false
	var order joinOrder
	if g.noWait {
		order = newJoinOrder(ring, zone, g.orderByInstanceID)
		ring = g.ringAhead(ring, id, zone, numTokens, ignoreReadOnly, order)
		var registered bool
		me, registered = ring.Ingesters[id]
		first = registered && len(me.Tokens) == 0
	}

	r := make([]uint32, 0, numTokens)
	usedTokens := map[uint32]string{}
	instanceTokens := make([][]uint32, 0, len(ring.Ingesters))
	tokensPerInstanceWithDistance := map[string]*totalTokenPerInstance{}

	for i, instance := range ring.GetIngesters() {
		for _, token := range instance.Tokens {
			usedTokens[token] = i
		}

		// Only take in consideration tokens from instances in the same AZ
		if instance.Zone != zone {
			continue
		}

		// When renewing (ignoreReadOnly) skip READONLY instances so the active instances rebalance; keep the current instance. Initial assignment passes false so READONLY warm-start instances still balance against each other.
		if ignoreReadOnly && instance.State == READONLY && i != id {
			continue
		}

		if first && i != id && !order.before(instance, i, me, id) {
			continue
		}

		instanceTokens = append(instanceTokens, instance.Tokens)

		// Do not add the current instance on the tokensPerInstanceWithDistance map as it will be used to create the heap
		// to calculate from what instance we should take ownership
		if i != id {
			// With noWait, ringAhead gave tokens to the instances that registered earlier. Do not count an
			// instance that still has no tokens.
			if g.noWait && len(instance.Tokens) == 0 {
				continue
			}

			tokensPerInstanceWithDistance[i] = &totalTokenPerInstance{id: i, zone: instance.Zone}

			if len(instance.Tokens) == 0 {
				// If there is more than one ingester with no tokens, use MinimizeSpread only for the first registered ingester.
				// In case of a tie, use the ingester ID as a tiebreaker.
				if instance.RegisteredTimestamp < ring.Ingesters[id].RegisteredTimestamp ||
					(instance.RegisteredTimestamp == ring.Ingesters[id].RegisteredTimestamp && i < id) {
					if force {
						return g.innerGenerator.GenerateTokens(ring, id, zone, numTokens, true, ignoreReadOnly)
					} else {
						return make([]uint32, 0)
					}
				}

				continue
			}
		}
	}

	zonalTokens := MergeTokens(instanceTokens)
	currentInstance := &totalTokenPerInstance{id: id, zone: zone}

	// If we don't have tokens to split, lets create the tokens randomly
	if len(zonalTokens) == 0 {
		return g.innerGenerator.GenerateTokens(ring, id, zone, numTokens, true, ignoreReadOnly)
	}

	// Populate the map tokensPerInstanceWithDistance with the tokens and total distance of each ingester.
	// This map will be later on used to create the heap in order to take tokens from the ingesters with most distance
	for i := 1; i <= len(zonalTokens); i++ {
		index := i % len(zonalTokens)
		if tokenInstanceId, ok := usedTokens[zonalTokens[index]]; ok && tokenInstanceId != id {
			instanceDistance, ok := tokensPerInstanceWithDistance[tokenInstanceId]
			if !ok {
				continue // Same token is shared to an ingester in different zone, skip
			}

			instanceDistance.tokens = append(instanceDistance.tokens, &tokenDistanceEntry{
				token:    zonalTokens[index],
				prev:     zonalTokens[i-1],
				distance: tokenDistance(zonalTokens[i-1], zonalTokens[index]),
			})
			instanceDistance.totalDistance += tokenDistance(zonalTokens[i-1], zonalTokens[index])
		} else if tokenInstanceId == id {
			// If the token is owned by the current instance, lets calculate the current distance
			currentInstance.tokens = append(currentInstance.tokens, &tokenDistanceEntry{
				token:    zonalTokens[index],
				prev:     zonalTokens[i-1],
				distance: tokenDistance(zonalTokens[i-1], zonalTokens[index]),
			})
			currentInstance.totalDistance += tokenDistance(zonalTokens[i-1], zonalTokens[index])
		}
	}

	distancesHeap := &tokenDistanceHeap{}

	for _, perInstance := range tokensPerInstanceWithDistance {
		// Don't add ingesters with no tokens to the heap
		if len(perInstance.tokens) == 0 {
			continue
		}
		sort.Slice(perInstance.tokens, func(i, j int) bool {
			return perInstance.tokens[i].distance > perInstance.tokens[j].distance
		})
		*distancesHeap = append(*distancesHeap, perInstance)
	}

	heap.Init(distancesHeap)

	expectedOwnership := float64(1) / (float64(len(tokensPerInstanceWithDistance) + 1))
	expectedOwnershipDistance := int64(expectedOwnership * maxTokenValue)

	for len(r) < numTokens {
		// If we don't have ingesters to take ownership or if the ownership was already completed we should fallback to
		// back fill the remaining tokens using the random algorithm
		if len(*distancesHeap) == 0 || currentInstance.totalDistance > expectedOwnershipDistance {
			r = append(r, g.innerGenerator.GenerateTokens(ring, id, zone, numTokens-len(r), true, ignoreReadOnly)...)
			break
		}

		// Calculating the expected distance per step taking in consideration the tokens already created
		expectedDistanceStep := (expectedOwnershipDistance - currentInstance.totalDistance) / int64(numTokens-len(r))

		m := heap.Pop(distancesHeap).(*totalTokenPerInstance)

		i := findFirst(len(m.tokens), func(x int) bool {
			return m.tokens[x].distance > expectedDistanceStep
		})

		if i >= len(m.tokens) {
			i = 0
		}
		tokenToSplit := m.tokens[i]
		m.tokens = append(m.tokens[:i], m.tokens[i+1:]...)

		if tokenToSplit.distance < expectedDistanceStep {
			expectedDistanceStep = tokenToSplit.distance - 1
		}

		var newToken uint32
		if int64(tokenToSplit.prev)+expectedDistanceStep > maxTokenValue {
			newToken = uint32(int64(tokenToSplit.prev) + expectedDistanceStep - maxTokenValue)
		} else {
			newToken = uint32(int64(tokenToSplit.prev) + expectedDistanceStep)
		}

		// If we hit a token we don't expect (e.g. readonly ingester), find the next available slot
		for _, taken := usedTokens[newToken]; taken && newToken != tokenToSplit.token; _, taken = usedTokens[newToken] {
			newToken++
		}

		if _, ok := usedTokens[newToken]; !ok {
			usedTokens[newToken] = id
			r = append(r, newToken)

			m.totalDistance -= tokenDistance(tokenToSplit.prev, newToken)
			tokenToSplit.distance -= tokenDistance(tokenToSplit.prev, newToken)

			currentInstance.tokens = append(currentInstance.tokens, &tokenDistanceEntry{
				token:    newToken,
				prev:     tokenToSplit.prev,
				distance: tokenDistance(tokenToSplit.prev, newToken),
			})

			if m.id != id {
				currentInstance.totalDistance += tokenDistance(tokenToSplit.prev, newToken)
			}

			// We can split this token more times
			if tokenToSplit.distance > expectedDistanceStep {
				tokenToSplit.prev = newToken
				m.tokens = append(m.tokens, tokenToSplit)
			}
		}

		if len(m.tokens) > 0 {
			heap.Push(distancesHeap, m)
		}
	}

	slices.Sort(r)

	return r
}

type tokenDistanceEntry struct {
	token, prev uint32
	distance    int64
}

type totalTokenPerInstance struct {
	id            string
	zone          string
	tokens        []*tokenDistanceEntry
	totalDistance int64
}

type tokenDistanceHeap []*totalTokenPerInstance

func (t tokenDistanceHeap) Len() int {
	return len(t)
}

func (t tokenDistanceHeap) Less(i, j int) bool {
	if t[i].totalDistance != t[j].totalDistance {
		return t[i].totalDistance > t[j].totalDistance
	}
	// The instance ID breaks a tie, so the same ring always gives the same tokens.
	return t[i].id < t[j].id
}

func (t tokenDistanceHeap) Swap(i, j int) {
	t[i], t[j] = t[j], t[i]
}

func (t *tokenDistanceHeap) Push(x any) {
	*t = append(*t, x.(*totalTokenPerInstance))
}

func (t *tokenDistanceHeap) Pop() any {
	old := *t
	n := len(old)
	x := old[n-1]
	*t = old[0 : n-1]
	return x
}

// tokenDistance returns the distance between the given tokens from and to.
// The distance between a token and itself is the whole ring, i.e., math.MaxUint32 + 1.
func tokenDistance(from, to uint32) int64 {
	if from < to {
		return int64(to - from)
	}
	// the trailing +1 is needed to ensure that token 0 is counted
	return maxTokenValue - int64(from) + int64(to) + 1
}

func findFirst(n int, f func(int) bool) int {
	for i := range n {
		if f(i) {
			return i
		}
	}
	return n
}

// ringAhead returns a copy of the ring in which the instances of the zone that registered before id
// and have no tokens yet have their tokens. The tokens are worked out in the order of joinOrder.
// Every instance gets the same tokens for the same instance, so no instance has to wait for another one.
func (g *MinimizeSpreadTokenGenerator) ringAhead(ring *Desc, id, zone string, numTokens int, ignoreReadOnly bool, order joinOrder) *Desc {
	me := ring.Ingesters[id]
	var tokenless []string
	for i, instance := range ring.Ingesters {
		if i == id || instance.Zone != zone || len(instance.Tokens) > 0 || !order.before(instance, i, me, id) {
			continue
		}
		if ignoreReadOnly && instance.State == READONLY {
			continue
		}
		tokenless = append(tokenless, i)
	}
	if len(tokenless) == 0 {
		return ring
	}
	sort.Slice(tokenless, func(a, b int) bool {
		return order.before(ring.Ingesters[tokenless[a]], tokenless[a], ring.Ingesters[tokenless[b]], tokenless[b])
	})

	ahead := &Desc{Ingesters: make(map[string]InstanceDesc, len(ring.Ingesters))}
	maps.Copy(ahead.Ingesters, ring.Ingesters)
	for _, a := range tokenless {
		desc := ahead.Ingesters[a]
		desc.Tokens = g.GenerateTokens(ahead, a, zone, numTokens+len(me.Tokens), true, ignoreReadOnly)
		ahead.Ingesters[a] = desc
	}
	return ahead
}

// lateRegistration is how much later than a higher-numbered instance of its StatefulSet an instance must register
// to be late. It is shorter than the join wait, so every instance that worked out its tokens without a late
// instance's row registered at least lateRegistration seconds before it.
const lateRegistration = int64(60)

// joinOrder gives each instance of a zone one sort key. The instances take their tokens in the order of the key.
// The key is the registration of the instance, and the instance ID breaks a tie. An instance with tokens and no
// registration goes first.
//
// With byInstanceID, the key of a pod of a StatefulSet is the earliest registration of the pod and the
// higher-numbered pods of the same StatefulSet, so the pods of one batch go in the order of their ordinal, and a
// scale-down removes the last ones first. A pod is late when a higher-numbered pod registered at least
// lateRegistration seconds before it. Those pods worked out their tokens without the late pod, so the key of a
// late pod is its own registration. An instance whose ID does not end in an ordinal keeps its registration as its
// key. The key uses registration times only, and a row that appears later does not change the key of an earlier
// row, so every instance that sees the same rows gets the same order.
type joinOrder struct {
	key map[string]orderKey
}

type orderKey struct {
	time  int64
	group string
	num   int
}

func newJoinOrder(ring *Desc, zone string, byInstanceID bool) joinOrder {
	type member struct {
		id  string
		num int
		reg int64
	}
	keys := map[string]orderKey{}
	byPrefix := map[string][]member{}
	for id, instance := range ring.Ingesters {
		if instance.Zone != zone {
			continue
		}
		if instance.RegisteredTimestamp == 0 && len(instance.Tokens) > 0 {
			keys[id] = orderKey{time: math.MinInt64, group: id, num: -1}
			continue
		}
		if byInstanceID {
			if prefix, num, ok := instanceOrdinal(id); ok {
				byPrefix[prefix] = append(byPrefix[prefix], member{id, num, instance.RegisteredTimestamp})
				continue
			}
		}
		keys[id] = orderKey{time: instance.RegisteredTimestamp, group: id, num: -1}
	}
	for prefix, members := range byPrefix {
		slices.SortFunc(members, func(a, b member) int { return b.num - a.num })
		// Walk from the highest number down, keeping the earliest registration of the higher numbers.
		earliest := int64(math.MaxInt64)
		for i := 0; i < len(members); {
			j := i
			for j < len(members) && members[j].num == members[i].num {
				j++
			}
			next := earliest
			for _, m := range members[i:j] {
				t := min(m.reg, earliest)
				if earliest != math.MaxInt64 && m.reg-earliest >= lateRegistration {
					t = m.reg
				}
				keys[m.id] = orderKey{time: t, group: prefix, num: m.num}
				next = min(next, m.reg)
			}
			earliest = next
			i = j
		}
	}
	return joinOrder{key: keys}
}

// before returns true if the instance a takes its tokens before the instance b.
func (o joinOrder) before(a InstanceDesc, aID string, b InstanceDesc, bID string) bool {
	ka, kb := o.key[aID], o.key[bID]
	if ka.time != kb.time {
		return ka.time < kb.time
	}
	if ka.group != kb.group {
		return ka.group < kb.group
	}
	if ka.num != kb.num {
		return ka.num < kb.num
	}
	return aID < bID
}

// instanceOrdinal splits an instance ID such as "ingester-zone-a-12" into the prefix "ingester-zone-a-" and the
// ordinal 12. The ordinal is the text after the last "-", written without a sign or padding. It returns false
// for any other ID.
func instanceOrdinal(id string) (string, int, bool) {
	i := strings.LastIndexByte(id, '-')
	if i < 0 {
		return "", 0, false
	}
	text := id[i+1:]
	if text == "" || len(text) > 9 || (len(text) > 1 && text[0] == '0') {
		return "", 0, false
	}
	for _, c := range []byte(text) {
		if c < '0' || c > '9' {
			return "", 0, false
		}
	}
	n, err := strconv.Atoi(text)
	if err != nil {
		return "", 0, false
	}
	return id[:i+1], n, true
}
