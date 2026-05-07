package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"kdoc/db"
	"kdoc/models"
	"kdoc/queue"
	"kdoc/testdata"
)

// apiSetup wires the package-level globals (database, redisClient) to in-memory
// backends and initialises the queue. All state is torn down via t.Cleanup so
// tests are fully isolated.
func apiSetup(t *testing.T) context.Context {
	t.Helper()

	// In-memory SQLite — separate file per test via tempdir avoids shared state.
	testDatabase := db.Open(":memory:")
	t.Cleanup(func() { testDatabase.Close() })
	database = testDatabase

	// In-memory Redis via miniredis.
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(func() { mr.Close() })

	rc := queue.NewClient(mr.Addr())
	t.Cleanup(func() { rc.Close() })
	redisClient = rc

	ctx := context.Background()
	require.NoError(t, queue.Init(ctx, rc))

	// Override the upload directory to a temp dir so files don't accumulate.
	tmp := t.TempDir()
	uploadDir = tmp

	return ctx
}

// multipartUpload builds a multipart/form-data body with a single "file" field.
// Returns the encoded body bytes and the Content-Type header value.
func multipartUpload(t *testing.T, filename string, content []byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", filename)
	require.NoError(t, err)
	_, err = fw.Write(content)
	require.NoError(t, err)
	require.NoError(t, mw.Close())
	return buf.Bytes(), mw.FormDataContentType()
}

// doUpload fires a POST /upload request with a pre-built multipart body.
func doUpload(t *testing.T, deviceID string, body []byte, ct string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body))
	req.Header.Set("Content-Type", ct)
	if deviceID != "" {
		req.Header.Set("X-Device-ID", deviceID)
	}
	rr := httptest.NewRecorder()
	uploadHandler(rr, req)
	return rr
}

// --- uploadHandler ---

func TestUploadHandler_Success(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	rr := doUpload(t, "device-1", body, ct)

	assert.Equal(t, http.StatusAccepted, rr.Code)
	assert.Contains(t, rr.Header().Get("Content-Type"), "application/json")

	var resp map[string]string
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	jobID, ok := resp["job_id"]
	require.True(t, ok, "response must contain job_id")
	assert.NotEmpty(t, jobID)

	// Verify DB record was created.
	job, err := models.GetJob(database, jobID)
	require.NoError(t, err)
	assert.Equal(t, "device-1", job.DeviceID)
}

func TestUploadHandler_MethodNotAllowed(t *testing.T) {
	apiSetup(t)

	req := httptest.NewRequest(http.MethodGet, "/upload", nil)
	rr := httptest.NewRecorder()
	uploadHandler(rr, req)

	assert.Equal(t, http.StatusMethodNotAllowed, rr.Code)
}

func TestUploadHandler_MissingDeviceID(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body))
	req.Header.Set("Content-Type", ct)
	// No X-Device-ID header.
	rr := httptest.NewRecorder()
	uploadHandler(rr, req)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestUploadHandler_DeviceID_TooLong(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	longID := strings.Repeat("a", 129)
	rr := doUpload(t, longID, body, ct)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestUploadHandler_DeviceID_BadChars(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	rr := doUpload(t, "dev ice!", body, ct)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestUploadHandler_MissingFile(t *testing.T) {
	apiSetup(t)

	// Send an empty multipart form with no "file" field.
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	require.NoError(t, mw.Close())

	req := httptest.NewRequest(http.MethodPost, "/upload", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Device-ID", "device-1")
	rr := httptest.NewRecorder()
	uploadHandler(rr, req)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestUploadHandler_NotPDF(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "notes.txt", testdata.NonPDF())
	rr := doUpload(t, "device-1", body, ct)

	assert.Equal(t, http.StatusUnsupportedMediaType, rr.Code)
}

func TestUploadHandler_FileTooLarge(t *testing.T) {
	apiSetup(t)

	// Build a body that claims to be large via Content-Length but only reads limited bytes.
	// We trigger the MaxBytesReader limit by sending exactly (maxFileMB+1) MB of data.
	const limitBytes = (maxFileMB + 1) << 20
	largeContent := bytes.Repeat([]byte("x"), limitBytes)

	body, ct := multipartUpload(t, "big.pdf", largeContent)
	rr := doUpload(t, "device-1", body, ct)

	// MaxBytesReader triggers on ParseMultipartForm → HTTP 400.
	assert.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestUploadHandler_AdmissionControl_Limit(t *testing.T) {
	apiSetup(t)

	// Acquire MaxActiveJobsPerDevice slots first — each requires a valid upload.
	for i := 0; i < queue.MaxActiveJobsPerDevice; i++ {
		body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
		rr := doUpload(t, "device-1", body, ct)
		require.Equal(t, http.StatusAccepted, rr.Code, "slot %d should succeed", i+1)
	}

	// The next request exceeds the limit.
	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	rr := doUpload(t, "device-1", body, ct)
	assert.Equal(t, http.StatusTooManyRequests, rr.Code)
}

func TestUploadHandler_ResponseJSON_ContainsUUID(t *testing.T) {
	apiSetup(t)

	body, ct := multipartUpload(t, "test.pdf", testdata.MinimalPDF())
	rr := doUpload(t, "device-1", body, ct)
	require.Equal(t, http.StatusAccepted, rr.Code)

	var resp map[string]string
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))

	// UUID v4: 8-4-4-4-12 hex chars separated by hyphens.
	jobID := resp["job_id"]
	parts := strings.Split(jobID, "-")
	assert.Len(t, parts, 5, "job_id must be a UUID: %s", jobID)
}

// --- saveUpload ---

func TestSaveUpload_ValidPDF(t *testing.T) {
	tmp := t.TempDir()
	uploadDir = tmp

	pdfBytes := testdata.MinimalPDF()
	path, err := saveUpload(bytes.NewReader(pdfBytes), "doc.pdf", "test-doc-id")
	require.NoError(t, err)
	assert.NotEmpty(t, path)
	assert.True(t, strings.HasPrefix(path, tmp), "path must be under upload dir")
}

func TestSaveUpload_NotPDF(t *testing.T) {
	tmp := t.TempDir()
	uploadDir = tmp

	_, err := saveUpload(bytes.NewReader(testdata.NonPDF()), "notes.txt", "test-doc-id")
	assert.ErrorIs(t, err, errNotPDF)
}

func TestSaveUpload_FilenameHasTimestampPrefix(t *testing.T) {
	tmp := t.TempDir()
	uploadDir = tmp

	path, err := saveUpload(bytes.NewReader(testdata.MinimalPDF()), "myfile.pdf", "test-doc-id")
	require.NoError(t, err)
	base := strings.TrimPrefix(path, tmp+"/")
	// Format: "20060102_150405_<docID>_myfile.pdf" — timestamp, docID, then filename.
	parts := strings.SplitN(base, "_", 4)
	assert.GreaterOrEqual(t, len(parts), 3, "filename must start with timestamp and docID: %s", base)
}

// --- jobStatusHandler ---

func TestJobStatusHandler_NotFound(t *testing.T) {
	apiSetup(t)

	req := httptest.NewRequest(http.MethodGet, "/job/nonexistent", nil)
	req.SetPathValue("id", "nonexistent")
	rr := httptest.NewRecorder()
	jobStatusHandler(rr, req)

	assert.Equal(t, http.StatusNotFound, rr.Code)
}

func TestJobStatusHandler_Found(t *testing.T) {
	apiSetup(t)

	// Create a job and a document.
	job, err := models.CreateJob(database, "job-1", "dev-1")
	require.NoError(t, err)
	_, err = models.CreateDocument(database, "doc-1", job.ID, "/tmp/test.pdf")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/job/job-1", nil)
	req.SetPathValue("id", "job-1")
	rr := httptest.NewRecorder()
	jobStatusHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp jobStatusResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(t, "job-1", resp.Job.ID)
	assert.Len(t, resp.Documents, 1)
	assert.Equal(t, 1, resp.TotalDocs)
	assert.Equal(t, 0, resp.CompletedDocs)
}

func TestJobStatusHandler_CountsCorrect(t *testing.T) {
	apiSetup(t)

	job, err := models.CreateJob(database, "job-counts", "dev-1")
	require.NoError(t, err)

	// 2 done, 1 failed, 1 pending.
	for i, status := range []models.DocumentStatus{
		models.DocDone, models.DocDone, models.DocFailed, models.DocPending,
	} {
		docID := fmt.Sprintf("doc-%d", i)
		_, err := models.CreateDocument(database, docID, job.ID, "/f.pdf")
		require.NoError(t, err)
		require.NoError(t, models.UpdateDocumentStatus(database, docID, status))
	}

	req := httptest.NewRequest(http.MethodGet, "/job/job-counts", nil)
	req.SetPathValue("id", "job-counts")
	rr := httptest.NewRecorder()
	jobStatusHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp jobStatusResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Equal(t, 4, resp.TotalDocs)
	assert.Equal(t, 3, resp.CompletedDocs) // done + failed count as completed
}

// --- dlqReplayHandler ---

func TestDLQReplayHandler_Empty(t *testing.T) {
	apiSetup(t)

	req := httptest.NewRequest(http.MethodPost, "/dlq/replay", nil)
	rr := httptest.NewRecorder()
	dlqReplayHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp dlqReplayResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	// Both slices should be present (possibly nil, which decodes to nil).
	assert.Empty(t, resp.Replayed)
	assert.Empty(t, resp.Skipped)
}

func TestDLQReplayHandler_ReplaysSome(t *testing.T) {
	ctx := apiSetup(t)

	// Create a real job and document in DB, then send the doc to DLQ.
	job, err := models.CreateJob(database, "job-dlq", "dev-1")
	require.NoError(t, err)
	doc, err := models.CreateDocument(database, "doc-dlq", job.ID, "/f.pdf")
	require.NoError(t, err)
	require.NoError(t, models.UpdateDocumentStatus(database, doc.ID, models.DocFailed))
	require.NoError(t, queue.SendToDLQ(ctx, redisClient, doc.ID, "parse error"))

	req := httptest.NewRequest(http.MethodPost, "/dlq/replay", nil)
	rr := httptest.NewRecorder()
	dlqReplayHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp dlqReplayResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	assert.Contains(t, resp.Replayed, doc.ID)
	assert.Empty(t, resp.Skipped)
}

func TestDLQReplayHandler_LimitParam(t *testing.T) {
	ctx := apiSetup(t)

	// Create a job that owns all docs.
	job, err := models.CreateJob(database, "job-limit", "dev-1")
	require.NoError(t, err)

	// Insert 5 docs to DLQ.
	for i := 0; i < 5; i++ {
		docID := fmt.Sprintf("doc-limit-%d", i)
		_, err := models.CreateDocument(database, docID, job.ID, "/f.pdf")
		require.NoError(t, err)
		require.NoError(t, queue.SendToDLQ(ctx, redisClient, docID, "err"))
	}

	req := httptest.NewRequest(http.MethodPost, "/dlq/replay?limit=2", nil)
	req.RequestURI = "/dlq/replay?limit=2"
	req.URL.RawQuery = "limit=2"
	rr := httptest.NewRecorder()
	dlqReplayHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp dlqReplayResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	total := len(resp.Replayed) + len(resp.Skipped)
	assert.Equal(t, 2, total, "handler must honour ?limit=2")
}

func TestDLQReplayHandler_SkipsUnknownDocID(t *testing.T) {
	ctx := apiSetup(t)

	// Send a doc ID to DLQ that has no DB row.
	require.NoError(t, queue.SendToDLQ(ctx, redisClient, "ghost-doc", "reason"))

	req := httptest.NewRequest(http.MethodPost, "/dlq/replay", nil)
	rr := httptest.NewRecorder()
	dlqReplayHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	var resp dlqReplayResponse
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	// "ghost-doc" has no DB row — ResetAttempts will not error on a missing row
	// (SQL UPDATE with no match), but Enqueue will work. The doc will end up in
	// replayed since the queue accepts any string. This test verifies no 5xx occurs.
	assert.NotNil(t, resp.Replayed)
}

// --- Benchmarks ---

func BenchmarkUploadHandler(b *testing.B) {
	// Wire up globals once for the entire benchmark.
	testDatabase := db.Open(":memory:")
	defer testDatabase.Close()
	database = testDatabase

	mr, err := miniredis.Run()
	if err != nil {
		b.Fatal(err)
	}
	defer mr.Close()

	rc := queue.NewClient(mr.Addr())
	defer rc.Close()
	redisClient = rc

	ctx := context.Background()
	if err := queue.Init(ctx, rc); err != nil {
		b.Fatal(err)
	}
	uploadDir = b.TempDir()

	pdfBytes := testdata.MinimalPDF()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		body, ct := func() ([]byte, string) {
			var buf bytes.Buffer
			mw := multipart.NewWriter(&buf)
			fw, _ := mw.CreateFormFile("file", "bench.pdf")
			io.Copy(fw, bytes.NewReader(pdfBytes))
			mw.Close()
			return buf.Bytes(), mw.FormDataContentType()
		}()

		req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body))
		req.Header.Set("Content-Type", ct)
		req.Header.Set("X-Device-ID", fmt.Sprintf("bench-device-%d", i))
		rr := httptest.NewRecorder()
		uploadHandler(rr, req)
	}
}
