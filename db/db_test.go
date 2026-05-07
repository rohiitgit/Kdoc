package db

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openTest opens a fresh in-memory SQLite database and registers cleanup.
func openTest(t *testing.T) *sql.DB {
	t.Helper()
	conn := Open(":memory:")
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestOpen_CreatesJobsTable(t *testing.T) {
	db := openTest(t)
	var count int
	err := db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='jobs'`,
	).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "jobs table should exist")
}

func TestOpen_CreatesDocumentsTable(t *testing.T) {
	db := openTest(t)
	var count int
	err := db.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='documents'`,
	).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "documents table should exist")
}

func TestOpen_Idempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	db1 := Open(path)
	defer db1.Close()
	db2 := Open(path)
	defer db2.Close()
	// Both opens must succeed without fatal — schema is idempotent.
	var count int
	err := db2.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table'`).Scan(&count)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, count, 2)
}

func TestOpen_WALMode(t *testing.T) {
	dir := t.TempDir()
	db := Open(filepath.Join(dir, "wal.db"))
	defer db.Close()
	var mode string
	err := db.QueryRow(`PRAGMA journal_mode`).Scan(&mode)
	require.NoError(t, err)
	assert.Equal(t, "wal", mode)
}

func TestOpen_InMemory(t *testing.T) {
	db := Open(":memory:")
	require.NotNil(t, db)
	defer db.Close()
	err := db.Ping()
	require.NoError(t, err)
}

func TestOpen_DocumentsTableHasAllColumns(t *testing.T) {
	db := openTest(t)
	// Insert a full row to verify all expected columns exist.
	_, err := db.Exec(`
		INSERT INTO jobs (id, device_id, status) VALUES ('j1', 'dev', 'pending')
	`)
	require.NoError(t, err)

	_, err = db.Exec(`
		INSERT INTO documents
			(id, job_id, file_path, status, result, attempts, enqueue_attempts, enqueued_at)
		VALUES
			('d1', 'j1', '/tmp/f.pdf', 'pending', NULL, 0, 0, NULL)
	`)
	require.NoError(t, err)
}

func TestOpen_MigrationsIdempotent(t *testing.T) {
	// Run Open on the same file three times; ALTER TABLE should not panic
	// even though columns already exist (errors are silently ignored).
	dir := t.TempDir()
	path := filepath.Join(dir, "mig.db")

	for i := 0; i < 3; i++ {
		db := Open(path)
		require.NotNil(t, db)
		db.Close()
	}
}
