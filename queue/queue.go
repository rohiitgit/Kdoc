package queue

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	StreamKey    = "kdoc:stream"
	DLQKey       = "kdoc:dlq"
	GroupName    = "workers"
	StuckTimeout = 2 * time.Minute

	DefaultRedisAddr = "localhost:6379"

	// MaxActiveJobsPerDevice is the maximum number of jobs a single device may
	// have in a non-terminal state (pending or processing) at once. Requests
	// that would exceed this limit are rejected with HTTP 429.
	MaxActiveJobsPerDevice = 5
)

func NewClient(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{Addr: addr})
}

// Init creates the consumer group and the stream (if not already present).
// Safe to call multiple times — ignores "group already exists" errors.
func Init(ctx context.Context, client *redis.Client) error {
	err := client.XGroupCreateMkStream(ctx, StreamKey, GroupName, "0").Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return fmt.Errorf("queue init: %w", err)
	}
	return nil
}

func deviceJobKey(deviceID string) string {
	return "kdoc:device:" + deviceID + ":active_jobs"
}

// TryAcquireJobSlot atomically increments the active-job counter for deviceID
// and checks it against MaxActiveJobsPerDevice.
// Returns (true, nil) when the slot is granted; (false, nil) when the device
// is already at its limit. The increment is rolled back on rejection so the
// counter always reflects the actual number of live jobs.
func TryAcquireJobSlot(ctx context.Context, client *redis.Client, deviceID string) (bool, error) {
	key := deviceJobKey(deviceID)
	count, err := client.Incr(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("acquire slot: %w", err)
	}
	// Set a safety-net TTL on the first acquisition so the key doesn't leak
	// if the worker crashes before releasing.
	if count == 1 {
		if err := client.Expire(ctx, key, 24*time.Hour).Err(); err != nil {
			log.Printf("queue: set TTL on slot key %s: %v", key, err)
		}
	}
	if count > MaxActiveJobsPerDevice {
		if err := client.Decr(ctx, key).Err(); err != nil {
			log.Printf("queue: rollback slot key %s: %v", key, err)
		}
		return false, nil
	}
	return true, nil
}

// ReleaseJobSlot decrements the active-job counter for deviceID.
// Call when a job reaches a terminal state (done or failed).
func ReleaseJobSlot(ctx context.Context, client *redis.Client, deviceID string) error {
	key := deviceJobKey(deviceID)
	remaining, err := client.Decr(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("release slot: %w", err)
	}
	if remaining <= 0 {
		if err := client.Del(ctx, key).Err(); err != nil {
			log.Printf("queue: delete slot key %s: %v", key, err)
		}
	}
	return nil
}

// processingLockTTL is the TTL for per-document processing locks. Must be
// longer than StuckTimeout so a legitimately slow extraction does not expire
// the lock before the worker finishes and acks.
const processingLockTTL = 5 * time.Minute

func processingLockKey(docID string) string {
	return "kdoc:processing:" + docID
}

// SetProcessingLock atomically acquires an exclusive per-doc processing lease
// using SET NX EX. Returns (true, nil) if acquired; (false, nil) if already
// held by another worker. Callers that receive false should ACK the duplicate
// message and skip processing to avoid burning through attempt counts.
func SetProcessingLock(ctx context.Context, client *redis.Client, docID, workerID string) (bool, error) {
	ok, err := client.SetNX(ctx, processingLockKey(docID), workerID, processingLockTTL).Result()
	if err != nil {
		return false, fmt.Errorf("set processing lock doc=%s: %w", docID, err)
	}
	return ok, nil
}

// ReleaseProcessingLock deletes the processing lock after a successful ack.
// On failure paths the lock is left to expire via its TTL.
func ReleaseProcessingLock(ctx context.Context, client *redis.Client, docID string) {
	if err := client.Del(ctx, processingLockKey(docID)).Err(); err != nil {
		log.Printf("queue: release processing lock doc=%s: %v", docID, err)
	}
}

// maxStreamLen is the approximate maximum number of messages retained in the
// stream. Older messages are trimmed on each XADD (approximate, O(1)).
// Size the value so the worker can never fall this far behind.
const maxStreamLen = 50_000

// Enqueue adds a document ID to the stream and trims it to maxStreamLen.
func Enqueue(ctx context.Context, client *redis.Client, docID string) error {
	return client.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamKey,
		MaxLen: maxStreamLen,
		Approx: true, // ~ flag: O(1) trimming at radix tree boundaries
		Values: map[string]string{"doc_id": docID},
	}).Err()
}

// Trim removes all stream entries older than the given duration.
// Run periodically (e.g. every hour) to enforce a time-based retention window.
func Trim(ctx context.Context, client *redis.Client, olderThan time.Duration) error {
	cutoff := time.Now().Add(-olderThan)
	// Stream IDs are "<unix-ms>-<seq>"; construct the minimum ID for the cutoff.
	minID := fmt.Sprintf("%d-0", cutoff.UnixMilli())
	return client.XTrimMinID(ctx, StreamKey, minID).Err()
}

// TrimDLQ removes DLQ entries older than the given duration.
// The DLQ has no consumer group so entries are never auto-removed; without
// periodic trimming it grows unboundedly. 7 days is a safe default — long
// enough for manual review, short enough to stay inspectable.
func TrimDLQ(ctx context.Context, client *redis.Client, olderThan time.Duration) error {
	cutoff := time.Now().Add(-olderThan)
	minID := fmt.Sprintf("%d-0", cutoff.UnixMilli())
	return client.XTrimMinID(ctx, DLQKey, minID).Err()
}

// Message is a decoded entry from the stream.
type Message struct {
	ID    string
	DocID string
}

// Dequeue returns up to count pending or new messages for this consumer.
// Phase 1: re-delivers any pending messages from a previous session (crash recovery).
// Phase 2: blocks up to 5s for new messages.
// Returns nil slice on timeout.
//
// Fetching a batch (count > 1) rather than one message at a time reduces the
// window in which a fast worker starves slower ones: each consumer claims a
// chunk of work before the next competitor can grab the same messages.
func Dequeue(ctx context.Context, client *redis.Client, consumer string, count int) ([]Message, error) {
	// Phase 1 — pending messages not yet acked by this consumer
	msgs, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    GroupName,
		Consumer: consumer,
		Streams:  []string{StreamKey, "0"},
		Count:    int64(count),
	}).Result()
	if err == nil && len(msgs) > 0 && len(msgs[0].Messages) > 0 {
		return toMessages(msgs[0].Messages), nil
	}

	// Phase 2 — block for new messages
	msgs, err = client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    GroupName,
		Consumer: consumer,
		Streams:  []string{StreamKey, ">"},
		Count:    int64(count),
		Block:    5 * time.Second,
	}).Result()
	if err == redis.Nil {
		return nil, nil // timeout
	}
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 || len(msgs[0].Messages) == 0 {
		return nil, nil
	}

	return toMessages(msgs[0].Messages), nil
}

// toMessages converts raw Redis stream messages to typed Message values.
// Entries where "doc_id" is absent or not a string are silently skipped —
// they indicate a corrupted or foreign message and should not crash the worker.
func toMessages(raw []redis.XMessage) []Message {
	out := make([]Message, 0, len(raw))
	for _, m := range raw {
		v, ok := m.Values["doc_id"]
		if !ok {
			continue
		}
		docID, ok := v.(string)
		if !ok {
			continue
		}
		out = append(out, Message{ID: m.ID, DocID: docID})
	}
	return out
}

// Ack acknowledges a message. O(1) — direct lookup in the stream's PEL.
func Ack(ctx context.Context, client *redis.Client, msgID string) error {
	return client.XAck(ctx, StreamKey, GroupName, msgID).Err()
}

// DLQEntry is a decoded entry from the dead-letter queue stream.
type DLQEntry struct {
	MsgID    string
	DocID    string
	Reason   string
	FailedAt string
}

// ReadDLQ returns up to limit entries from the dead-letter queue, oldest first.
// Used by the replay endpoint to enumerate what needs manual intervention.
func ReadDLQ(ctx context.Context, client *redis.Client, limit int) ([]DLQEntry, error) {
	msgs, err := client.XRangeN(ctx, DLQKey, "-", "+", int64(limit)).Result()
	if err != nil {
		return nil, fmt.Errorf("read dlq: %w", err)
	}
	out := make([]DLQEntry, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, DLQEntry{
			MsgID:    m.ID,
			DocID:    fmt.Sprint(m.Values["doc_id"]),
			Reason:   fmt.Sprint(m.Values["reason"]),
			FailedAt: fmt.Sprint(m.Values["failed_at"]),
		})
	}
	return out, nil
}

// SendToDLQ writes a failed message to the dead-letter queue stream.
// The DLQ has no consumer group — inspect with XRANGE kdoc:dlq - +
// or replay by re-enqueueing doc IDs to the main stream.
func SendToDLQ(ctx context.Context, client *redis.Client, docID, reason string) error {
	return client.XAdd(ctx, &redis.XAddArgs{
		Stream: DLQKey,
		Values: map[string]string{
			"doc_id":    docID,
			"reason":    reason,
			"failed_at": time.Now().UTC().Format(time.RFC3339),
		},
	}).Err()
}

// Reap claims messages that have been pending longer than StuckTimeout
// (e.g. from a hanging worker) and reassigns them to this consumer so the
// next Dequeue (phase 1) will pick them up.
func Reap(ctx context.Context, client *redis.Client, consumer string) (int, error) {
	claimed, _, err := client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   StreamKey,
		Group:    GroupName,
		Consumer: consumer,
		MinIdle:  StuckTimeout,
		Start:    "0-0",
		Count:    10,
	}).Result()
	if err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
	return len(claimed), nil
}
