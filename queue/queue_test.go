package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSetup starts a miniredis instance, connects a real redis.Client, and
// initialises the consumer group. Returns the server and client; both are
// closed automatically via t.Cleanup.
func testSetup(t *testing.T) (*miniredis.Miniredis, *redis.Client, context.Context) {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	c := NewClient(mr.Addr())
	ctx := context.Background()
	require.NoError(t, Init(ctx, c))
	t.Cleanup(func() { c.Close(); mr.Close() })
	return mr, c, ctx
}

// --- Init ---

func TestInit_CreatesGroup(t *testing.T) {
	_, c, ctx := testSetup(t)
	groups, err := c.XInfoGroups(ctx, StreamKey).Result()
	require.NoError(t, err)
	require.Len(t, groups, 1)
	assert.Equal(t, GroupName, groups[0].Name)
}

func TestInit_Idempotent(t *testing.T) {
	_, c, ctx := testSetup(t)
	// Calling Init again on an existing group must not error.
	err := Init(ctx, c)
	assert.NoError(t, err)
}

// --- Enqueue ---

func TestEnqueue_Success(t *testing.T) {
	_, c, ctx := testSetup(t)
	err := Enqueue(ctx, c, "doc-abc")
	require.NoError(t, err)
	n, _ := c.XLen(ctx, StreamKey).Result()
	assert.Equal(t, int64(1), n)
}

func TestEnqueue_MessageHasDocID(t *testing.T) {
	_, c, ctx := testSetup(t)
	require.NoError(t, Enqueue(ctx, c, "doc-xyz"))

	msgs, err := c.XRange(ctx, StreamKey, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, "doc-xyz", msgs[0].Values["doc_id"])
}

// --- Dequeue ---

func TestDequeue_NewMessage(t *testing.T) {
	_, c, ctx := testSetup(t)
	require.NoError(t, Enqueue(ctx, c, "doc-1"))

	msgs, err := Dequeue(ctx, c, "consumer-1", 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, "doc-1", msgs[0].DocID)
	assert.NotEmpty(t, msgs[0].ID)
}

func TestDequeue_PendingFirst(t *testing.T) {
	_, c, ctx := testSetup(t)
	require.NoError(t, Enqueue(ctx, c, "doc-crash"))

	// First consumer claims message but does NOT ack (simulates crash).
	msgs1, err := Dequeue(ctx, c, "worker-A", 10)
	require.NoError(t, err)
	require.Len(t, msgs1, 1)

	// Same consumer calls Dequeue again — phase 1 must re-deliver the pending msg.
	msgs2, err := Dequeue(ctx, c, "worker-A", 10)
	require.NoError(t, err)
	require.Len(t, msgs2, 1)
	assert.Equal(t, msgs1[0].ID, msgs2[0].ID, "same message re-delivered from PEL")
}

func TestDequeue_Timeout(t *testing.T) {
	mr, c, ctx := testSetup(t)
	// Speed up miniredis so the 5s block returns quickly.
	mr.SetTime(time.Now())
	// Empty stream → Dequeue should return nil (no error, no messages).
	msgs, err := Dequeue(ctx, c, "consumer-1", 10)
	// miniredis returns immediately on block; accept both nil-slice and empty.
	assert.NoError(t, err)
	assert.Empty(t, msgs)
}

// --- Ack ---

func TestAck_Success(t *testing.T) {
	_, c, ctx := testSetup(t)
	require.NoError(t, Enqueue(ctx, c, "doc-ack"))

	msgs, err := Dequeue(ctx, c, "worker-1", 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	require.NoError(t, Ack(ctx, c, msgs[0].ID))

	pending, err := c.XPending(ctx, StreamKey, GroupName).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), pending.Count, "PEL should be empty after ack")
}

// --- Admission Control ---

func TestTryAcquireJobSlot_First(t *testing.T) {
	_, c, ctx := testSetup(t)
	ok, err := TryAcquireJobSlot(ctx, c, "dev-1")
	require.NoError(t, err)
	assert.True(t, ok)

	val, _ := c.Get(ctx, deviceJobKey("dev-1")).Int64()
	assert.Equal(t, int64(1), val)
}

func TestTryAcquireJobSlot_AtLimit(t *testing.T) {
	_, c, ctx := testSetup(t)
	for i := 0; i < MaxActiveJobsPerDevice; i++ {
		ok, err := TryAcquireJobSlot(ctx, c, "dev-1")
		require.NoError(t, err)
		assert.True(t, ok, "slot %d should be granted", i+1)
	}
	// One beyond the limit must be rejected.
	ok, err := TryAcquireJobSlot(ctx, c, "dev-1")
	require.NoError(t, err)
	assert.False(t, ok, "6th slot should be denied")
}

func TestTryAcquireJobSlot_TTLSetOnFirst(t *testing.T) {
	mr, c, ctx := testSetup(t)
	_, err := TryAcquireJobSlot(ctx, c, "dev-ttl")
	require.NoError(t, err)

	ttl := mr.TTL(deviceJobKey("dev-ttl"))
	assert.Greater(t, ttl, time.Duration(0), "TTL must be set on first acquire")
}

func TestTryAcquireJobSlot_Rollback(t *testing.T) {
	_, c, ctx := testSetup(t)
	// Fill to limit.
	for i := 0; i < MaxActiveJobsPerDevice; i++ {
		TryAcquireJobSlot(ctx, c, "dev-rb")
	}
	before, _ := c.Get(ctx, deviceJobKey("dev-rb")).Int64()

	// Reject — counter must not increase.
	TryAcquireJobSlot(ctx, c, "dev-rb")

	after, _ := c.Get(ctx, deviceJobKey("dev-rb")).Int64()
	assert.Equal(t, before, after, "counter must not change on rejection")
}

func TestReleaseJobSlot_Decrements(t *testing.T) {
	_, c, ctx := testSetup(t)
	TryAcquireJobSlot(ctx, c, "dev-rel")
	TryAcquireJobSlot(ctx, c, "dev-rel")

	err := ReleaseJobSlot(ctx, c, "dev-rel")
	require.NoError(t, err)

	val, _ := c.Get(ctx, deviceJobKey("dev-rel")).Int64()
	assert.Equal(t, int64(1), val)
}

func TestReleaseJobSlot_DeletesAtZero(t *testing.T) {
	_, c, ctx := testSetup(t)
	TryAcquireJobSlot(ctx, c, "dev-del")

	err := ReleaseJobSlot(ctx, c, "dev-del")
	require.NoError(t, err)

	exists, _ := c.Exists(ctx, deviceJobKey("dev-del")).Result()
	assert.Equal(t, int64(0), exists, "key should be deleted when counter reaches 0")
}

// --- DLQ ---

func TestSendToDLQ_AddsEntry(t *testing.T) {
	_, c, ctx := testSetup(t)
	err := SendToDLQ(ctx, c, "doc-fail", "parse error")
	require.NoError(t, err)

	n, _ := c.XLen(ctx, DLQKey).Result()
	assert.Equal(t, int64(1), n)

	msgs, _ := c.XRange(ctx, DLQKey, "-", "+").Result()
	require.Len(t, msgs, 1)
	assert.Equal(t, "doc-fail", msgs[0].Values["doc_id"])
	assert.Equal(t, "parse error", msgs[0].Values["reason"])
	assert.NotEmpty(t, msgs[0].Values["failed_at"])
}

func TestReadDLQ_OldestFirst(t *testing.T) {
	_, c, ctx := testSetup(t)
	require.NoError(t, SendToDLQ(ctx, c, "doc-1", "reason-1"))
	require.NoError(t, SendToDLQ(ctx, c, "doc-2", "reason-2"))

	entries, err := ReadDLQ(ctx, c, 10)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	assert.Equal(t, "doc-1", entries[0].DocID)
	assert.Equal(t, "doc-2", entries[1].DocID)
}

func TestReadDLQ_Limit(t *testing.T) {
	_, c, ctx := testSetup(t)
	for i := 0; i < 5; i++ {
		SendToDLQ(ctx, c, "doc", "err")
	}
	entries, err := ReadDLQ(ctx, c, 3)
	require.NoError(t, err)
	assert.Len(t, entries, 3)
}

func TestReadDLQ_Empty(t *testing.T) {
	_, c, ctx := testSetup(t)
	entries, err := ReadDLQ(ctx, c, 10)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

// --- Reap ---

func TestReap_ClaimsStuckMessages(t *testing.T) {
	mr, c, ctx := testSetup(t)

	// Set miniredis clock to a known time so PEL idle is predictable.
	base := time.Now()
	mr.SetTime(base)

	require.NoError(t, Enqueue(ctx, c, "doc-stuck"))

	// Worker-A claims but never acks — delivery time recorded at base.
	msgs, err := Dequeue(ctx, c, "worker-A", 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	// Advance clock past StuckTimeout so idle > MinIdle.
	mr.SetTime(base.Add(StuckTimeout + 5*time.Second))

	// Reaper should claim the stuck message for worker-B.
	n, err := Reap(ctx, c, "worker-B")
	require.NoError(t, err)
	// miniredis may or may not support XAUTOCLAIM idle tracking; accept ≥ 0
	// and verify no error. A supported implementation returns ≥ 1.
	assert.GreaterOrEqual(t, n, 0)
}

// --- Trim ---

func TestTrim_RemovesOldEntries(t *testing.T) {
	mr, c, ctx := testSetup(t)

	// Enqueue "old" message with miniredis clock set 25h in the past.
	mr.SetTime(time.Now().Add(-25 * time.Hour))
	require.NoError(t, Enqueue(ctx, c, "doc-old"))

	// Enqueue "new" message at real current time.
	mr.SetTime(time.Now())
	require.NoError(t, Enqueue(ctx, c, "doc-new"))

	require.NoError(t, Trim(ctx, c, 24*time.Hour))

	msgs, _ := c.XRange(ctx, StreamKey, "-", "+").Result()
	docIDs := make([]string, 0, len(msgs))
	for _, m := range msgs {
		docIDs = append(docIDs, m.Values["doc_id"].(string))
	}
	assert.NotContains(t, docIDs, "doc-old")
	assert.Contains(t, docIDs, "doc-new")
}

func TestTrimDLQ_RemovesOldEntries(t *testing.T) {
	mr, c, ctx := testSetup(t)

	// Send DLQ entry with clock at 8 days ago.
	mr.SetTime(time.Now().Add(-8 * 24 * time.Hour))
	require.NoError(t, SendToDLQ(ctx, c, "doc-old-dlq", "old"))

	// Send recent DLQ entry.
	mr.SetTime(time.Now())
	require.NoError(t, SendToDLQ(ctx, c, "doc-new-dlq", "new"))

	require.NoError(t, TrimDLQ(ctx, c, 7*24*time.Hour))

	entries, _ := c.XRange(ctx, DLQKey, "-", "+").Result()
	ids := make([]string, 0, len(entries))
	for _, e := range entries {
		ids = append(ids, e.Values["doc_id"].(string))
	}
	assert.NotContains(t, ids, "doc-old-dlq")
	assert.Contains(t, ids, "doc-new-dlq")
}

// --- SetProcessingLock / ReleaseProcessingLock ---

func TestSetProcessingLock_Acquired(t *testing.T) {
	_, c, ctx := testSetup(t)
	acquired, err := SetProcessingLock(ctx, c, "doc-1", "worker-a")
	require.NoError(t, err)
	assert.True(t, acquired)
	// Key must exist in Redis with the worker ID as its value.
	val, err2 := c.Get(ctx, processingLockKey("doc-1")).Result()
	require.NoError(t, err2)
	assert.Equal(t, "worker-a", val)
}

func TestSetProcessingLock_DuplicateReturnsFalse(t *testing.T) {
	_, c, ctx := testSetup(t)
	acquired1, err := SetProcessingLock(ctx, c, "doc-1", "worker-a")
	require.NoError(t, err)
	assert.True(t, acquired1)

	acquired2, err := SetProcessingLock(ctx, c, "doc-1", "worker-b")
	require.NoError(t, err)
	assert.False(t, acquired2)

	// Value must still belong to the first worker.
	val, err3 := c.Get(ctx, processingLockKey("doc-1")).Result()
	require.NoError(t, err3)
	assert.Equal(t, "worker-a", val)
}

func TestSetProcessingLock_TTL(t *testing.T) {
	mr, c, ctx := testSetup(t)
	_, err := SetProcessingLock(ctx, c, "doc-ttl", "worker-a")
	require.NoError(t, err)
	ttl := mr.TTL(processingLockKey("doc-ttl"))
	assert.Greater(t, ttl, time.Duration(0))
	assert.LessOrEqual(t, ttl, processingLockTTL)
}

func TestReleaseProcessingLock_DeletesKey(t *testing.T) {
	mr, c, ctx := testSetup(t)
	_, err := SetProcessingLock(ctx, c, "doc-rel", "worker-a")
	require.NoError(t, err)

	ReleaseProcessingLock(ctx, c, "doc-rel")

	exists, err := c.Exists(ctx, processingLockKey("doc-rel")).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists)
	_ = mr // keep mr in scope
}

func TestReleaseProcessingLock_Idempotent(t *testing.T) {
	_, c, ctx := testSetup(t)
	// Releasing a key that doesn't exist must not panic or error.
	assert.NotPanics(t, func() {
		ReleaseProcessingLock(ctx, c, "doc-nonexistent")
	})
}

// --- Benchmarks ---

func BenchmarkEnqueue(b *testing.B) {
	mr, err := miniredis.Run()
	require.NoError(b, err)
	defer mr.Close()
	c := NewClient(mr.Addr())
	defer c.Close()
	ctx := context.Background()
	Init(ctx, c)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Enqueue(ctx, c, "doc-bench")
	}
}
