package models

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"kdoc/db"
)

// testDB opens an in-memory SQLite database for the duration of the test.
func testDB(t *testing.T) *sql.DB {
	t.Helper()
	conn := db.Open(":memory:")
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestCreateJob(t *testing.T) {
	d := testDB(t)
	job, err := CreateJob(d, "job-1", "device-A")
	require.NoError(t, err)
	require.NotNil(t, job)
	assert.Equal(t, "job-1", job.ID)
	assert.Equal(t, "device-A", job.DeviceID)
	assert.Equal(t, JobPending, job.Status)
	assert.False(t, job.CreatedAt.IsZero())
	assert.False(t, job.UpdatedAt.IsZero())
}

func TestCreateJob_DuplicateID(t *testing.T) {
	d := testDB(t)
	_, err := CreateJob(d, "dup", "dev")
	require.NoError(t, err)
	_, err = CreateJob(d, "dup", "dev")
	assert.Error(t, err, "duplicate primary key must error")
}

func TestGetJob_Found(t *testing.T) {
	d := testDB(t)
	_, err := CreateJob(d, "j1", "dev")
	require.NoError(t, err)

	job, err := GetJob(d, "j1")
	require.NoError(t, err)
	require.NotNil(t, job)
	assert.Equal(t, "j1", job.ID)
	assert.Equal(t, "dev", job.DeviceID)
}

func TestGetJob_NotFound(t *testing.T) {
	d := testDB(t)
	_, err := GetJob(d, "nonexistent")
	assert.ErrorIs(t, err, sql.ErrNoRows)
}

func TestUpdateJobStatus_AllTransitions(t *testing.T) {
	statuses := []JobStatus{JobPending, JobProcessing, JobDone, JobFailed}
	for _, status := range statuses {
		t.Run(string(status), func(t *testing.T) {
			d := testDB(t)
			_, err := CreateJob(d, "j1", "dev")
			require.NoError(t, err)

			err = UpdateJobStatus(d, "j1", status)
			require.NoError(t, err)

			job, err := GetJob(d, "j1")
			require.NoError(t, err)
			assert.Equal(t, status, job.Status)
		})
	}
}

func TestUpdateJobStatus_UnknownID(t *testing.T) {
	d := testDB(t)
	// No error for unknown ID — SQL UPDATE silently matches 0 rows.
	err := UpdateJobStatus(d, "ghost", JobDone)
	assert.NoError(t, err)
}

func TestUpdateJobStatus_UpdatesTimestamp(t *testing.T) {
	d := testDB(t)
	_, err := CreateJob(d, "j1", "dev")
	require.NoError(t, err)

	before, err := GetJob(d, "j1")
	require.NoError(t, err)

	err = UpdateJobStatus(d, "j1", JobProcessing)
	require.NoError(t, err)

	after, err := GetJob(d, "j1")
	require.NoError(t, err)

	assert.True(t, !after.UpdatedAt.Before(before.UpdatedAt),
		"updated_at must not decrease after status change")
}

func BenchmarkCreateJob(b *testing.B) {
	d := db.Open(":memory:")
	defer d.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := string(rune('a' + i%26))
		_ = id
		CreateJob(d, generateID(i), "dev")
	}
}

func BenchmarkGetJob(b *testing.B) {
	d := db.Open(":memory:")
	defer d.Close()
	CreateJob(d, "bench-job", "dev")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		GetJob(d, "bench-job")
	}
}

// generateID returns a unique string ID for benchmarks.
func generateID(n int) string {
	return "bench-" + string([]byte{
		byte('a' + (n/100000)%26),
		byte('a' + (n/10000)%26),
		byte('a' + (n/1000)%26),
		byte('a' + (n/100)%26),
		byte('a' + (n/10)%26),
		byte('a' + n%26),
	})
}
