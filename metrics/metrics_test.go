package metrics

import (
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
)

// newTestVec creates an isolated limitedCounterVec backed by a fresh registry
// so each test doesn't pollute the global prometheus.DefaultRegisterer.
func newTestVec(maxCardinality int) *limitedCounterVec {
	reg := prometheus.NewRegistry()
	vec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "test_docs_failed_by_device_total",
		Help: "test counter",
	}, []string{"device_id"})
	reg.MustRegister(vec)
	return newLimitedCounterVec(vec, maxCardinality, "_overflow")
}

func TestLimitedCounterVec_BelowCap(t *testing.T) {
	lcv := newTestVec(5)
	for _, id := range []string{"a", "b", "c"} {
		lcv.Inc(id)
	}
	// Three unique IDs, all under cap — none should land in overflow.
	assert.Len(t, lcv.seen, 3)
	_, overflow := lcv.seen["_overflow"]
	assert.False(t, overflow)
}

func TestLimitedCounterVec_AtCap(t *testing.T) {
	lcv := newTestVec(3)
	for _, id := range []string{"a", "b", "c"} {
		lcv.Inc(id)
	}
	assert.Len(t, lcv.seen, 3)
	_, overflow := lcv.seen["_overflow"]
	assert.False(t, overflow, "exactly at cap: no overflow bucket used")
}

func TestLimitedCounterVec_AboveCap(t *testing.T) {
	lcv := newTestVec(3)
	for _, id := range []string{"a", "b", "c"} {
		lcv.Inc(id)
	}
	// Fourth unique device exceeds cap — goes to overflow.
	lcv.Inc("d")
	assert.Len(t, lcv.seen, 3, "seen map must not grow beyond cap")
}

func TestLimitedCounterVec_SameDeviceDoesNotOverflow(t *testing.T) {
	lcv := newTestVec(2)
	lcv.Inc("a")
	lcv.Inc("a") // same ID again
	lcv.Inc("b")
	// Only 2 unique IDs — cap is 2, no overflow.
	assert.Len(t, lcv.seen, 2)
}

func TestLimitedCounterVec_OverflowBucketName(t *testing.T) {
	lcv := newTestVec(1)
	lcv.Inc("a") // fills cap
	// "b" exceeds cap — should be tracked as "_overflow", not stored in seen.
	lcv.Inc("b")
	assert.Len(t, lcv.seen, 1)
	_, hasA := lcv.seen["a"]
	assert.True(t, hasA)
}

func TestLimitedCounterVec_ConcurrentSafety(t *testing.T) {
	lcv := newTestVec(100)
	var wg sync.WaitGroup
	const goroutines = 500
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			// Mix of unique and repeated IDs to exercise both paths.
			lcv.Inc("shared-device")
			lcv.Inc("device-" + string(rune('a'+n%26)))
		}(i)
	}
	wg.Wait()
	// As long as we didn't race (detected by -race flag), this is a pass.
	// Seen map can have at most 100 entries (cap).
	assert.LessOrEqual(t, len(lcv.seen), 100)
}

func TestLimitedCounterVec_ExactlyAtCapThenNewDevice(t *testing.T) {
	const cap = 10
	lcv := newTestVec(cap)
	// Fill exactly to cap.
	for i := 0; i < cap; i++ {
		lcv.Inc(string(rune('a' + i)))
	}
	assert.Len(t, lcv.seen, cap)

	// Any new unique device beyond cap must not grow seen.
	for _, id := range []string{"z1", "z2", "z3"} {
		lcv.Inc(id)
		assert.Len(t, lcv.seen, cap, "seen must not grow past cap for id=%s", id)
	}
}
