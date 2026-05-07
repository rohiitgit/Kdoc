package models

import (
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"kdoc/db"
)

// makeJob creates a prerequisite job row in the test DB.
func makeJob(t *testing.T, d *sql.DB, jobID, deviceID string) {
	t.Helper()
	_, err := CreateJob(d, jobID, deviceID)
	require.NoError(t, err)
}

func TestCreateDocument(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	doc, err := CreateDocument(d, "doc-1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)
	require.NotNil(t, doc)
	assert.Equal(t, "doc-1", doc.ID)
	assert.Equal(t, "j1", doc.JobID)
	assert.Equal(t, "/tmp/f.pdf", doc.FilePath)
	assert.Equal(t, DocPending, doc.Status)
	assert.Nil(t, doc.Result)
	assert.Equal(t, 0, doc.Attempts)
	assert.Equal(t, 0, doc.EnqueueAttempts)
	assert.Nil(t, doc.EnqueuedAt)
	assert.False(t, doc.CreatedAt.IsZero())
}

func TestCreateDocument_MissingJob(t *testing.T) {
	d := testDB(t)
	// No job row — FK constraint should fail.
	_, err := CreateDocument(d, "doc-1", "nonexistent-job", "/tmp/f.pdf")
	assert.Error(t, err)
}

func TestGetDocument_NotFound(t *testing.T) {
	d := testDB(t)
	_, err := GetDocument(d, "ghost")
	assert.ErrorIs(t, err, sql.ErrNoRows)
}

func TestGetDocumentsByJobID_Empty(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	docs, err := GetDocumentsByJobID(d, "j1")
	require.NoError(t, err)
	assert.Empty(t, docs)
}

func TestGetDocumentsByJobID_Multiple(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	for i, id := range []string{"d1", "d2", "d3"} {
		path := "/tmp/" + string(rune('a'+i)) + ".pdf"
		_, err := CreateDocument(d, id, "j1", path)
		require.NoError(t, err)
	}

	docs, err := GetDocumentsByJobID(d, "j1")
	require.NoError(t, err)
	assert.Len(t, docs, 3)
}

func TestCountsByJobID_AllPending(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	for _, id := range []string{"d1", "d2"} {
		_, err := CreateDocument(d, id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
	}

	total, completed, err := CountsByJobID(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, 0, completed)
}

func TestCountsByJobID_AllDone(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	for _, id := range []string{"d1", "d2"} {
		_, err := CreateDocument(d, id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
		require.NoError(t, UpdateDocumentStatus(d, id, DocDone))
	}

	total, completed, err := CountsByJobID(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, 2, completed)
}

func TestCountsByJobID_Mixed(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	// d1=done, d2=failed, d3=pending
	for _, tc := range []struct {
		id     string
		status DocumentStatus
	}{
		{"d1", DocDone}, {"d2", DocFailed}, {"d3", DocPending},
	} {
		_, err := CreateDocument(d, tc.id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
		if tc.status != DocPending {
			require.NoError(t, UpdateDocumentStatus(d, tc.id, tc.status))
		}
	}

	total, completed, err := CountsByJobID(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Equal(t, 2, completed, "done+failed counts as completed")
}

func TestFinaliseJob_NotAllComplete(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf") // pending
	require.NoError(t, err)
	_, err = CreateDocument(d, "d2", "j1", "/tmp/f.pdf")
	require.NoError(t, err)
	require.NoError(t, UpdateDocumentStatus(d, "d2", DocDone))

	finalised, err := FinaliseJob(d, "j1")
	require.NoError(t, err)
	assert.False(t, finalised)

	job, err := GetJob(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, JobPending, job.Status, "job should remain pending")
}

func TestFinaliseJob_AllDone_NoFailures(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	for _, id := range []string{"d1", "d2"} {
		_, err := CreateDocument(d, id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
		require.NoError(t, UpdateDocumentStatus(d, id, DocDone))
	}

	finalised, err := FinaliseJob(d, "j1")
	require.NoError(t, err)
	assert.True(t, finalised)

	job, err := GetJob(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, JobDone, job.Status)
}

func TestFinaliseJob_AllDone_WithFailures(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)
	require.NoError(t, UpdateDocumentStatus(d, "d1", DocDone))
	_, err = CreateDocument(d, "d2", "j1", "/tmp/f.pdf")
	require.NoError(t, err)
	require.NoError(t, UpdateDocumentStatus(d, "d2", DocFailed))

	finalised, err := FinaliseJob(d, "j1")
	require.NoError(t, err)
	assert.True(t, finalised)

	job, err := GetJob(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, JobFailed, job.Status)
}

func TestFinaliseJob_AlreadyTerminal(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)
	require.NoError(t, UpdateDocumentStatus(d, "d1", DocDone))

	// First call finalises the job.
	finalised, err := FinaliseJob(d, "j1")
	require.NoError(t, err)
	require.True(t, finalised)

	// Second call: all docs still done, so completed == total.
	// FinaliseJob does not guard against re-transition, but the caller
	// can check the return value. The job stays in its terminal status.
	_, err = FinaliseJob(d, "j1")
	require.NoError(t, err)
	// status remains done (idempotent status write)
	job, err := GetJob(d, "j1")
	require.NoError(t, err)
	assert.Equal(t, JobDone, job.Status)
}

func TestClaimNextPending_NoPending(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	doc, err := ClaimNextPending(d, "j1")
	require.NoError(t, err)
	assert.Nil(t, doc)
}

func TestClaimNextPending_ClaimsOldest(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/a.pdf")
	require.NoError(t, err)
	_, err = CreateDocument(d, "d2", "j1", "/tmp/b.pdf")
	require.NoError(t, err)

	doc, err := ClaimNextPending(d, "j1")
	require.NoError(t, err)
	require.NotNil(t, doc)
	assert.Equal(t, "d1", doc.ID, "oldest doc (d1) should be claimed first")
	assert.Equal(t, DocumentStatus("queued"), doc.Status)
	assert.NotNil(t, doc.EnqueuedAt)
}

func TestClaimNextPending_Concurrent(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	// Insert N documents.
	const N = 5
	for i := 0; i < N; i++ {
		id := "doc-" + string(rune('a'+i))
		_, err := CreateDocument(d, id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
	}

	// Have N goroutines race to claim.
	claimed := make(chan string, N)
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			doc, err := ClaimNextPending(d, "j1")
			if err == nil && doc != nil {
				claimed <- doc.ID
			}
		}()
	}
	wg.Wait()
	close(claimed)

	// Each claimed doc ID should appear exactly once.
	seen := map[string]int{}
	for id := range claimed {
		seen[id]++
	}
	for id, count := range seen {
		assert.Equal(t, 1, count, "doc %s should be claimed exactly once", id)
	}
}

func TestIncrementAttempts(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	n, err := IncrementAttempts(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	n, err = IncrementAttempts(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

func TestIncrementEnqueueAttempts(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	n, err := IncrementEnqueueAttempts(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	n, err = IncrementEnqueueAttempts(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

func TestUpdateDocumentResult(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	err = UpdateDocumentResult(d, "d1", "extracted text here")
	require.NoError(t, err)

	doc, err := GetDocument(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, DocDone, doc.Status)
	require.NotNil(t, doc.Result)
	assert.Equal(t, "extracted text here", *doc.Result)
}

func TestUpdateDocumentStatus_AllStatuses(t *testing.T) {
	statuses := []DocumentStatus{DocPending, DocProcessing, DocDone, DocFailed}
	for _, status := range statuses {
		t.Run(string(status), func(t *testing.T) {
			d := testDB(t)
			makeJob(t, d, "j1", "dev")
			_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
			require.NoError(t, err)

			err = UpdateDocumentStatus(d, "d1", status)
			require.NoError(t, err)

			doc, err := GetDocument(d, "d1")
			require.NoError(t, err)
			assert.Equal(t, status, doc.Status)
		})
	}
}

func TestResetAttempts(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	// Increment attempts, set status to failed, mark enqueued.
	IncrementAttempts(d, "d1")
	IncrementAttempts(d, "d1")
	IncrementEnqueueAttempts(d, "d1")
	UpdateDocumentStatus(d, "d1", DocFailed)
	MarkEnqueued(d, "d1")

	err = ResetAttempts(d, "d1")
	require.NoError(t, err)

	doc, err := GetDocument(d, "d1")
	require.NoError(t, err)
	assert.Equal(t, 0, doc.Attempts)
	assert.Equal(t, 0, doc.EnqueueAttempts)
	assert.Equal(t, DocPending, doc.Status)
	assert.Nil(t, doc.EnqueuedAt, "enqueued_at must be cleared")
}

func TestMarkEnqueued(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	doc, err := GetDocument(d, "d1")
	require.NoError(t, err)
	assert.Nil(t, doc.EnqueuedAt)

	err = MarkEnqueued(d, "d1")
	require.NoError(t, err)

	doc, err = GetDocument(d, "d1")
	require.NoError(t, err)
	assert.NotNil(t, doc.EnqueuedAt)
}

func TestCountStuckDocs_None(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	count, err := CountStuckDocs(d, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

func TestCountStuckDocs_EnqueuedAtNull(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	// A freshly created doc with enqueued_at=NULL should NOT be stuck yet
	// (created_at is ~now, well within the 15-minute threshold).
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	count, err := CountStuckDocs(d, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 0, count, "fresh doc with enqueued_at=NULL is not stuck yet")
}

func TestCountStuckDocs_NullEnqueuedAt_OldDoc(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	// Backdate created_at to simulate an old doc where MarkEnqueued never ran.
	oldTime := time.Now().UTC().Add(-30 * time.Minute)
	_, err = d.Exec(`UPDATE documents SET created_at = ?, updated_at = ? WHERE id = 'd1'`, oldTime, oldTime)
	require.NoError(t, err)

	count, err := CountStuckDocs(d, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "old doc with enqueued_at=NULL should be counted as stuck via created_at")
}

func TestStuckDocs_NullEnqueuedAt_Included(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	oldTime := time.Now().UTC().Add(-30 * time.Minute)
	_, err = d.Exec(`UPDATE documents SET created_at = ?, updated_at = ? WHERE id = 'd1'`, oldTime, oldTime)
	require.NoError(t, err)

	docs, err := StuckDocs(d, 15*time.Minute, 10)
	require.NoError(t, err)
	require.Len(t, docs, 1, "old doc with NULL enqueued_at must appear in StuckDocs")
	assert.Equal(t, "d1", docs[0].ID)
}

func TestStuckDocs_OrderedByCoalesce(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	// d1: enqueued_at=NULL, created_at=60m ago (oldest reference time)
	_, err := CreateDocument(d, "d1", "j1", "/tmp/a.pdf")
	require.NoError(t, err)
	t1 := time.Now().UTC().Add(-60 * time.Minute)
	_, err = d.Exec(`UPDATE documents SET created_at = ?, updated_at = ? WHERE id = 'd1'`, t1, t1)
	require.NoError(t, err)

	// d2: enqueued_at=30m ago (reference via enqueued_at)
	_, err = CreateDocument(d, "d2", "j1", "/tmp/b.pdf")
	require.NoError(t, err)
	t2 := time.Now().UTC().Add(-30 * time.Minute)
	_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = 'd2'`, t2)
	require.NoError(t, err)

	docs, err := StuckDocs(d, 15*time.Minute, 10)
	require.NoError(t, err)
	require.Len(t, docs, 2)
	assert.Equal(t, "d1", docs[0].ID, "d1 (60m via created_at) must precede d2 (30m via enqueued_at)")
	assert.Equal(t, "d2", docs[1].ID)
}

func TestCountStuckDocs_WithinThreshold(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	// Set enqueued_at to 1 second ago using Go time (same format as CountStuckDocs uses).
	recentTime := time.Now().UTC().Add(-1 * time.Second)
	_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = 'd1'`, recentTime)
	require.NoError(t, err)

	count, err := CountStuckDocs(d, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 0, count, "doc enqueued 1s ago is not stuck (threshold=15m)")
}

func TestCountStuckDocs_PastThreshold(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	_, err := CreateDocument(d, "d1", "j1", "/tmp/f.pdf")
	require.NoError(t, err)

	// Manually set enqueued_at to 30 minutes ago.
	pastTime := time.Now().UTC().Add(-30 * time.Minute)
	_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = 'd1'`, pastTime)
	require.NoError(t, err)

	count, err := CountStuckDocs(d, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestStuckDocs_Limit(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")
	pastTime := time.Now().UTC().Add(-30 * time.Minute)
	for i := 0; i < 5; i++ {
		id := "d" + string(rune('1'+i))
		_, err := CreateDocument(d, id, "j1", "/tmp/f.pdf")
		require.NoError(t, err)
		_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = ?`, pastTime, id)
		require.NoError(t, err)
	}

	docs, err := StuckDocs(d, 15*time.Minute, 3)
	require.NoError(t, err)
	assert.Len(t, docs, 3, "limit=3 must cap returned docs")
}

func TestStuckDocs_OrderedByEnqueuedAt(t *testing.T) {
	d := testDB(t)
	makeJob(t, d, "j1", "dev")

	t1 := time.Now().UTC().Add(-60 * time.Minute)
	t2 := time.Now().UTC().Add(-30 * time.Minute)

	_, err := CreateDocument(d, "d2", "j1", "/tmp/b.pdf")
	require.NoError(t, err)
	_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = 'd2'`, t2)
	require.NoError(t, err)

	_, err = CreateDocument(d, "d1", "j1", "/tmp/a.pdf")
	require.NoError(t, err)
	_, err = d.Exec(`UPDATE documents SET enqueued_at = ? WHERE id = 'd1'`, t1)
	require.NoError(t, err)

	docs, err := StuckDocs(d, 15*time.Minute, 10)
	require.NoError(t, err)
	require.Len(t, docs, 2)
	assert.Equal(t, "d1", docs[0].ID, "oldest enqueued_at must come first")
	assert.Equal(t, "d2", docs[1].ID)
}

func BenchmarkClaimNextPending(b *testing.B) {
	d := db.Open(":memory:")
	defer d.Close()
	CreateJob(d, "j1", "dev")
	for i := 0; i < b.N; i++ {
		id := generateID(i)
		CreateDocument(d, id, "j1", "/tmp/f.pdf")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ClaimNextPending(d, "j1")
	}
}
