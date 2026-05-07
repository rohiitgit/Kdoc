package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"kdoc/db"
	_ "kdoc/metrics" // register metrics on startup
	"kdoc/models"
	"kdoc/queue"
)

var uploadDir = "./uploads"

const (
	maxFileMB  = 50
	listenAddr = ":8080"
)

var (
	database    *sql.DB
	redisClient *redis.Client
)

var errNotPDF = errors.New("only PDF files are accepted")

// validDeviceID matches device IDs that are safe to use as Prometheus label
// values: 1–128 chars, alphanumeric plus dash, underscore, and dot.
// This bounds label cardinality — Prometheus retains every distinct label value
// it has ever seen, so unbounded/user-generated IDs cause cardinality explosion.
var validDeviceID = regexp.MustCompile(`^[A-Za-z0-9_\-\.]{1,128}$`)

func releaseSlotOnError(deviceID string) {
	if err := queue.ReleaseJobSlot(context.Background(), redisClient, deviceID); err != nil {
		log.Printf("upload: release slot device=%s: %v", deviceID, err)
	}
}

// saveUpload validates that f is a PDF and writes it to the uploads directory.
// Returns the destination path. Returns errNotPDF for content-type mismatches.
func saveUpload(f io.ReadSeeker, originalName, docID string) (string, error) {
	buf := make([]byte, 512)
	n, err := f.Read(buf)
	if err != nil && err != io.EOF {
		return "", err
	}
	if ct := http.DetectContentType(buf[:n]); ct != "application/pdf" {
		return "", errNotPDF
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	timestamp := time.Now().Format("20060102_150405")
	destPath := filepath.Join(uploadDir, fmt.Sprintf("%s_%s_%s", timestamp, docID, filepath.Base(originalName)))
	dst, err := os.Create(destPath)
	if err != nil {
		return "", err
	}
	defer dst.Close()
	if _, err := io.Copy(dst, f); err != nil {
		return "", err
	}
	return destPath, nil
}

// createJobAndEnqueue creates job and document DB records then enqueues the doc.
// MarkEnqueued is called before Enqueue so that if Enqueue fails, the doc has
// a non-NULL enqueued_at and the reconciler can detect and re-enqueue it.
func createJobAndEnqueue(ctx context.Context, deviceID, destPath, docID string) (*models.Job, *models.Document, error) {
	jobID := uuid.NewString()
	job, err := models.CreateJob(database, jobID, deviceID)
	if err != nil {
		return nil, nil, err
	}
	doc, err := models.CreateDocument(database, docID, jobID, destPath)
	if err != nil {
		return nil, nil, err
	}
	if err := models.MarkEnqueued(database, doc.ID); err != nil {
		return nil, nil, err
	}
	if err := queue.Enqueue(ctx, redisClient, doc.ID); err != nil {
		log.Printf("upload: enqueue doc=%s: %v (reconciler will recover)", doc.ID, err)
		return nil, nil, err
	}
	return job, doc, nil
}

// jobStatusResponse is the typed response body for GET /job/{id}.
type jobStatusResponse struct {
	Job           *models.Job       `json:"job"`
	TotalDocs     int               `json:"total_docs"`
	CompletedDocs int               `json:"completed_docs"`
	Documents     []models.Document `json:"documents"`
}

// dlqReplayResponse is the typed response body for POST /dlq/replay.
type dlqReplayResponse struct {
	Replayed []string `json:"replayed"`
	Skipped  []string `json:"skipped"`
}

// uploadHandler accepts a PDF, persists job+document records, and kicks off async processing.
func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	deviceID := r.Header.Get("X-Device-ID")
	if !validDeviceID.MatchString(deviceID) {
		http.Error(w, "X-Device-ID must be 1–128 chars, alphanumeric/dash/underscore/dot", http.StatusBadRequest)
		return
	}

	// Admission control: reject if this device already has too many active jobs.
	// The slot is released by the worker when the job reaches a terminal state.
	acquired, err := queue.TryAcquireJobSlot(r.Context(), redisClient, deviceID)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if !acquired {
		http.Error(w, fmt.Sprintf("too many active jobs (limit %d)", queue.MaxActiveJobsPerDevice), http.StatusTooManyRequests)
		return
	}
	// Release the slot on any error path after this point.
	slotReleased := false
	defer func() {
		if !slotReleased {
			releaseSlotOnError(deviceID)
		}
	}()

	r.Body = http.MaxBytesReader(w, r.Body, maxFileMB<<20)
	if err := r.ParseMultipartForm(maxFileMB << 20); err != nil {
		http.Error(w, "file too large or invalid form", http.StatusBadRequest)
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "missing 'file' field in form", http.StatusBadRequest)
		return
	}
	defer file.Close()

	docID := uuid.NewString()
	destPath, err := saveUpload(file, header.Filename, docID)
	if err != nil {
		if errors.Is(err, errNotPDF) {
			http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
		} else {
			http.Error(w, "failed to save file", http.StatusInternalServerError)
		}
		return
	}

	job, doc, err := createJobAndEnqueue(r.Context(), deviceID, destPath, docID)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	slotReleased = true // job is live; worker will release the slot on completion
	log.Printf("created job=%s doc=%s device=%s file=%s", job.ID, doc.ID, deviceID, destPath)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(map[string]string{"job_id": job.ID}); err != nil {
		log.Printf("upload: encode response: %v", err)
	}
}

// jobStatusHandler returns the job and its documents array.
// Route: GET /job/{id}
func jobStatusHandler(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	if jobID == "" {
		http.Error(w, "missing job id", http.StatusBadRequest)
		return
	}

	job, err := models.GetJob(database, jobID)
	if err != nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	docs, err := models.GetDocumentsByJobID(database, jobID)
	if err != nil {
		http.Error(w, "failed to fetch documents", http.StatusInternalServerError)
		return
	}
	total, completed, err := models.CountsByJobID(database, jobID)
	if err != nil {
		http.Error(w, "failed to fetch counts", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(jobStatusResponse{
		Job:           job,
		TotalDocs:     total,
		CompletedDocs: completed,
		Documents:     docs,
	}); err != nil {
		log.Printf("job status: encode response: %v", err)
	}
}

// dlqReplayHandler re-enqueues documents from the dead-letter queue after
// resetting their attempt counters. Without the reset, a replayed doc would
// immediately hit the maxAttempts guard in validate() and loop back to the DLQ.
//
// Query params:
//
//	limit (int, default 50) — maximum number of DLQ entries to replay per call
//
// The DLQ entries themselves are not deleted; they serve as an audit trail.
// If a doc fails again it will be re-added to the DLQ.
func dlqReplayHandler(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if s := r.URL.Query().Get("limit"); s != "" {
		var n int
		if _, err := fmt.Sscanf(s, "%d", &n); err == nil && n > 0 {
			limit = n
		}
	}

	entries, err := queue.ReadDLQ(r.Context(), redisClient, limit)
	if err != nil {
		http.Error(w, "failed to read DLQ", http.StatusInternalServerError)
		return
	}

	var replayed, skipped []string
	for _, e := range entries {
		if err := models.ResetAttempts(database, e.DocID); err != nil {
			log.Printf("dlq replay: reset doc=%s: %v", e.DocID, err)
			skipped = append(skipped, e.DocID)
			continue
		}
		if err := queue.Enqueue(r.Context(), redisClient, e.DocID); err != nil {
			log.Printf("dlq replay: enqueue doc=%s: %v", e.DocID, err)
			skipped = append(skipped, e.DocID)
			continue
		}
		if err := models.MarkEnqueued(database, e.DocID); err != nil {
			log.Printf("dlq replay: mark enqueued doc=%s: %v", e.DocID, err)
		}
		replayed = append(replayed, e.DocID)
		log.Printf("dlq replay: re-enqueued doc=%s reason=%q", e.DocID, e.Reason)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(dlqReplayResponse{
		Replayed: replayed,
		Skipped:  skipped,
	}); err != nil {
		log.Printf("dlq replay: encode response: %v", err)
	}
}

func main() {
	if err := os.MkdirAll(uploadDir, 0755); err != nil {
		log.Fatalf("cannot create uploads dir: %v", err)
	}

	dbPath := os.Getenv("DB_PATH")
	if dbPath == "" {
		dbPath = "./kdoc.db"
	}
	database = db.Open(dbPath)
	defer database.Close()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = queue.DefaultRedisAddr
	}
	redisClient = queue.NewClient(redisAddr)
	defer redisClient.Close()

	if err := queue.Init(context.Background(), redisClient); err != nil {
		log.Fatalf("queue init: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /upload", uploadHandler)
	mux.HandleFunc("GET /job/{id}", jobStatusHandler)
	mux.HandleFunc("POST /dlq/replay", dlqReplayHandler)
	mux.Handle("GET /metrics", promhttp.Handler())

	log.Printf("server listening on %s", listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
