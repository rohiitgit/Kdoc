package models

import (
	"database/sql"
	"time"
)

type DocumentStatus string

const (
	DocPending    DocumentStatus = "pending"
	DocProcessing DocumentStatus = "processing"
	DocDone       DocumentStatus = "done"
	DocFailed     DocumentStatus = "failed"
)

type Document struct {
	ID              string         `json:"id"`
	JobID           string         `json:"job_id"`
	FilePath        string         `json:"file_path"`
	Status          DocumentStatus `json:"status"`
	Result          *string        `json:"result"`
	Attempts        int            `json:"attempts"`
	EnqueueAttempts int            `json:"enqueue_attempts"`
	EnqueuedAt      *time.Time     `json:"enqueued_at"`
	CreatedAt       time.Time      `json:"created_at"`
	UpdatedAt       time.Time      `json:"updated_at"`
}

const docCols = `id, job_id, file_path, status, result, attempts, enqueue_attempts, enqueued_at, created_at, updated_at`

type scanner interface {
	Scan(dest ...any) error
}

func scanDoc(s scanner) (Document, error) {
	var d Document
	err := s.Scan(&d.ID, &d.JobID, &d.FilePath, &d.Status, &d.Result, &d.Attempts, &d.EnqueueAttempts, &d.EnqueuedAt, &d.CreatedAt, &d.UpdatedAt)
	return d, err
}

func CreateDocument(db *sql.DB, id, jobID, filePath string) (*Document, error) {
	_, err := db.Exec(
		`INSERT INTO documents (id, job_id, file_path, status) VALUES (?, ?, ?, ?)`,
		id, jobID, filePath, DocPending,
	)
	if err != nil {
		return nil, err
	}
	return GetDocument(db, id)
}

func GetDocument(db *sql.DB, id string) (*Document, error) {
	row := db.QueryRow(`SELECT `+docCols+` FROM documents WHERE id = ?`, id)
	d, err := scanDoc(row)
	if err != nil {
		return nil, err
	}
	return &d, nil
}

func GetDocumentsByJobID(db *sql.DB, jobID string) ([]Document, error) {
	rows, err := db.Query(`SELECT `+docCols+` FROM documents WHERE job_id = ?`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	docs := []Document{}
	for rows.Next() {
		d, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		docs = append(docs, d)
	}
	return docs, rows.Err()
}

// CountsByJobID returns total and completed (done+failed) document counts for a job.
func CountsByJobID(db *sql.DB, jobID string) (total, completed int, err error) {
	err = db.QueryRow(
		`SELECT COUNT(*),
		        SUM(CASE WHEN status IN ('done','failed') THEN 1 ELSE 0 END)
		 FROM documents WHERE job_id = ?`, jobID,
	).Scan(&total, &completed)
	return
}

// FinaliseJob marks the job done or failed once all its documents are terminal.
// Call after every document reaches a terminal state.
// Returns true if the job was actually transitioned to a terminal state on
// this call — the caller should release any per-device admission slot.
func FinaliseJob(db *sql.DB, jobID string) (bool, error) {
	total, completed, err := CountsByJobID(db, jobID)
	if err != nil || completed < total {
		return false, err // not all docs done yet
	}

	var failures int
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM documents WHERE job_id = ? AND status = 'failed'`, jobID,
	).Scan(&failures); err != nil {
		return false, err
	}

	status := JobDone
	if failures > 0 {
		status = JobFailed
	}
	return true, UpdateJobStatus(db, jobID, status)
}

// IncrementAttempts bumps the attempt counter and returns the new value.
func IncrementAttempts(db *sql.DB, id string) (int, error) {
	_, err := db.Exec(
		`UPDATE documents SET attempts = attempts + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?`, id,
	)
	if err != nil {
		return 0, err
	}
	var attempts int
	err = db.QueryRow(`SELECT attempts FROM documents WHERE id = ?`, id).Scan(&attempts)
	return attempts, err
}

func UpdateDocumentResult(db *sql.DB, id string, result string) error {
	_, err := db.Exec(
		`UPDATE documents SET status = ?, result = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
		DocDone, result, id,
	)
	return err
}

// ClaimNextPending atomically promotes the oldest pending document for jobID
// to 'queued' status and returns it, or nil if no pending docs remain.
//
// The UPDATE…RETURNING is a single atomic SQLite operation: only one caller
// ever gets a non-empty result for the same doc, eliminating the race where
// two workers would both read the same pending doc and double-enqueue it.
// A caller that loses the race gets sql.ErrNoRows → returns (nil, nil).
func ClaimNextPending(db *sql.DB, jobID string) (*Document, error) {
	now := time.Now().UTC()
	row := db.QueryRow(
		`UPDATE documents
		 SET status = 'queued', enqueued_at = ?, updated_at = ?
		 WHERE id = (
		     SELECT id FROM documents
		     WHERE job_id = ? AND status = 'pending'
		     ORDER BY created_at ASC LIMIT 1
		 )
		 RETURNING `+docCols,
		now, now, jobID,
	)
	d, err := scanDoc(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil // no pending docs, or another worker claimed the last one
		}
		return nil, err
	}
	return &d, nil
}

func UpdateDocumentStatus(db *sql.DB, id string, status DocumentStatus) error {
	_, err := db.Exec(
		`UPDATE documents SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
		status, id,
	)
	return err
}

// ResetAttempts prepares a failed document for manual replay from the DLQ.
// It zeroes both attempt counters, clears enqueued_at (so the reconciler does
// not treat it as a stuck-stream entry), and resets status to 'pending'.
// The caller must re-enqueue the document and call MarkEnqueued afterward.
func ResetAttempts(db *sql.DB, id string) error {
	_, err := db.Exec(
		`UPDATE documents
		 SET attempts = 0, enqueue_attempts = 0, status = 'pending', enqueued_at = NULL,
		     updated_at = CURRENT_TIMESTAMP
		 WHERE id = ?`, id,
	)
	return err
}

// IncrementEnqueueAttempts bumps the enqueue-attempt counter and returns the
// new value. Called when queue.Enqueue fails so that repeatedly un-enqueueable
// documents are eventually abandoned to the DLQ rather than cycling forever.
func IncrementEnqueueAttempts(db *sql.DB, id string) (int, error) {
	_, err := db.Exec(
		`UPDATE documents SET enqueue_attempts = enqueue_attempts + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?`, id,
	)
	if err != nil {
		return 0, err
	}
	var n int
	err = db.QueryRow(`SELECT enqueue_attempts FROM documents WHERE id = ?`, id).Scan(&n)
	return n, err
}

// MarkEnqueued stamps enqueued_at for a document.
// Call immediately after a successful queue.Enqueue. Resetting the timestamp
// on re-enqueue (reconciler path) restarts the staleness clock so the same
// doc is not re-enqueued again on the next reconciler tick.
//
// Uses Go's time.Now() rather than SQLite's CURRENT_TIMESTAMP so that
// CountStuckDocs/StuckDocs can compare against Go time.Time parameters
// in the same serialisation format.
func MarkEnqueued(db *sql.DB, id string) error {
	now := time.Now().UTC()
	_, err := db.Exec(
		`UPDATE documents SET enqueued_at = ?, updated_at = ? WHERE id = ?`, now, now, id,
	)
	return err
}

// CountStuckDocs returns the total number of documents that match the stuck
// criteria (same filter as StuckDocs). Used by the reconciler to decide its
// adaptive batch size before fetching the actual rows.
func CountStuckDocs(db *sql.DB, olderThan time.Duration) (int, error) {
	cutoff := time.Now().UTC().Add(-olderThan)
	var count int
	err := db.QueryRow(
		`SELECT COUNT(*) FROM documents
		 WHERE status IN ('pending', 'queued')
		   AND COALESCE(enqueued_at, created_at) < ?`, cutoff,
	).Scan(&count)
	return count, err
}

// StuckDocs returns documents that entered the stream but were never picked up.
//
// Two cases are matched:
//   - status='queued': claimed by advanceJob (ClaimNextPending), set to queued
//     atomically, but the XADD or worker claim never happened — either Enqueue
//     failed or the stream entry was trimmed by MAXLEN.
//   - status='pending' with enqueued_at set: enqueued via the upload path
//     (not ClaimNextPending), then trimmed before any worker claimed it.
//
// Limit caps the batch to avoid a thundering-herd re-enqueue after a large trim.
func StuckDocs(db *sql.DB, olderThan time.Duration, limit int) ([]Document, error) {
	cutoff := time.Now().UTC().Add(-olderThan)
	rows, err := db.Query(
		`SELECT `+docCols+`
		 FROM documents
		 WHERE status IN ('pending', 'queued')
		   AND COALESCE(enqueued_at, created_at) < ?
		 ORDER BY COALESCE(enqueued_at, created_at) ASC
		 LIMIT ?`, cutoff, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var docs []Document
	for rows.Next() {
		d, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		docs = append(docs, d)
	}
	return docs, rows.Err()
}
