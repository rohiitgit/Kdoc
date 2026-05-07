package db

import (
	"database/sql"
	"log"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
    id         TEXT PRIMARY KEY,
    device_id  TEXT NOT NULL DEFAULT '',
    status     TEXT NOT NULL DEFAULT 'pending',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS documents (
    id          TEXT PRIMARY KEY,
    job_id      TEXT NOT NULL REFERENCES jobs(id),
    file_path   TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending',
    result           TEXT,
    attempts         INT  NOT NULL DEFAULT 0,
    enqueue_attempts INT  NOT NULL DEFAULT 0,
    enqueued_at      DATETIME,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
);
`

func Open(path string) *sql.DB {
	conn, err := sql.Open("sqlite", path)
	if err != nil {
		log.Fatalf("db: open %s: %v", path, err)
	}
	conn.SetMaxOpenConns(1)
	conn.SetMaxIdleConns(1)
	// modernc.org/sqlite requires PRAGMAs to be executed explicitly;
	// DSN parameters are not honoured by this driver.
	if _, err := conn.Exec(`
		PRAGMA journal_mode=WAL;
		PRAGMA foreign_keys=ON;
		PRAGMA synchronous=NORMAL;
		PRAGMA temp_store=MEMORY;
		PRAGMA mmap_size=268435456;
		PRAGMA busy_timeout=30000;
	`); err != nil {
		log.Fatalf("db: pragmas: %v", err)
	}
	if _, err := conn.Exec(schema); err != nil {
		log.Fatalf("db: migrate: %v", err)
	}
	// Safe to run on existing DBs — ignored if column already exists
	conn.Exec(`ALTER TABLE documents ADD COLUMN attempts INT NOT NULL DEFAULT 0`)
	conn.Exec(`ALTER TABLE documents ADD COLUMN enqueued_at DATETIME`)
	conn.Exec(`ALTER TABLE documents ADD COLUMN enqueue_attempts INT NOT NULL DEFAULT 0`)
	conn.Exec(`ALTER TABLE jobs ADD COLUMN device_id TEXT NOT NULL DEFAULT ''`)
	return conn
}
