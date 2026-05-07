package models

import (
	"database/sql"
	"time"
)

type JobStatus string

const (
	JobPending    JobStatus = "pending"
	JobProcessing JobStatus = "processing"
	JobDone       JobStatus = "done"
	JobFailed     JobStatus = "failed"
)

type Job struct {
	ID        string    `json:"id"`
	DeviceID  string    `json:"device_id"`
	Status    JobStatus `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func CreateJob(db *sql.DB, id, deviceID string) (*Job, error) {
	_, err := db.Exec(
		`INSERT INTO jobs (id, device_id, status) VALUES (?, ?, ?)`,
		id, deviceID, JobPending,
	)
	if err != nil {
		return nil, err
	}
	return GetJob(db, id)
}

func GetJob(db *sql.DB, id string) (*Job, error) {
	row := db.QueryRow(
		`SELECT id, device_id, status, created_at, updated_at FROM jobs WHERE id = ?`, id,
	)
	var j Job
	if err := row.Scan(&j.ID, &j.DeviceID, &j.Status, &j.CreatedAt, &j.UpdatedAt); err != nil {
		return nil, err
	}
	return &j, nil
}

func UpdateJobStatus(db *sql.DB, id string, status JobStatus) error {
	_, err := db.Exec(
		`UPDATE jobs SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`,
		status, id,
	)
	return err
}
