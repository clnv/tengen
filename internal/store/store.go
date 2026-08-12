package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/model"
	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS schema_version (
  version INTEGER NOT NULL
);
INSERT INTO schema_version(version)
SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM schema_version);

CREATE TABLE IF NOT EXISTS runs (
  id TEXT PRIMARY KEY,
  test_json BLOB NOT NULL,
  state TEXT NOT NULL,
  submitted_ns INTEGER NOT NULL,
  start_ns INTEGER NOT NULL DEFAULT 0,
  end_ns INTEGER NOT NULL DEFAULT 0,
  degraded INTEGER NOT NULL DEFAULT 0,
  reasons_json BLOB NOT NULL DEFAULT '[]',
  summary_json BLOB,
  updated_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS assignments (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  agent_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  assignment_json BLOB NOT NULL,
  last_sequence INTEGER NOT NULL DEFAULT 0,
  final INTEGER NOT NULL DEFAULT 0,
  metrics_json BLOB NOT NULL DEFAULT '{"phases":[]}',
  UNIQUE(run_id, agent_id)
);

CREATE INDEX IF NOT EXISTS assignments_run_id ON assignments(run_id);
CREATE INDEX IF NOT EXISTS runs_submitted_ns ON runs(submitted_ns DESC);

CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  at_ns INTEGER NOT NULL,
  kind TEXT NOT NULL,
  message TEXT NOT NULL
);
`

type Store struct {
	db   *sql.DB
	path string
}

func Open(ctx context.Context, path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("store: database path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("store: create state directory: %w", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("store: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	for _, pragma := range []string{
		"PRAGMA busy_timeout=5000",
		"PRAGMA journal_mode=WAL",
		"PRAGMA foreign_keys=ON",
		"PRAGMA locking_mode=EXCLUSIVE",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: %s: %w", pragma, err)
		}
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	return &Store{db: db, path: path}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) CreateRun(ctx context.Context, run tengen.Run) error {
	testJSON, err := json.Marshal(run.Test)
	if err != nil {
		return err
	}
	reasonsJSON, err := json.Marshal(run.Reasons)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO runs(id,test_json,state,submitted_ns,start_ns,end_ns,degraded,reasons_json,updated_ns) VALUES(?,?,?,?,?,?,?,?,?)`,
		run.ID, testJSON, run.State, unixNano(run.SubmittedAt), unixNano(run.StartAt), unixNano(run.EndAt), run.Degraded, reasonsJSON, time.Now().UnixNano())
	return err
}

func (s *Store) UpdateRun(ctx context.Context, run tengen.Run) error {
	testJSON, err := json.Marshal(run.Test)
	if err != nil {
		return err
	}
	reasonsJSON, err := json.Marshal(run.Reasons)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE runs SET test_json=?,state=?,start_ns=?,end_ns=?,degraded=?,reasons_json=?,updated_ns=? WHERE id=?`,
		testJSON, run.State, unixNano(run.StartAt), unixNano(run.EndAt), run.Degraded, reasonsJSON, time.Now().UnixNano(), run.ID)
	if err != nil {
		return err
	}
	return requireChanged(result, "run", run.ID)
}

func (s *Store) GetRun(ctx context.Context, id string) (tengen.Run, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id,test_json,state,submitted_ns,start_ns,end_ns,degraded,reasons_json FROM runs WHERE id=?`, id)
	return scanRun(row)
}

func (s *Store) ListRuns(ctx context.Context, limit int) ([]tengen.Run, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,test_json,state,submitted_ns,start_ns,end_ns,degraded,reasons_json FROM runs ORDER BY submitted_ns DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []tengen.Run
	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, run)
	}
	return result, rows.Err()
}

type rowScanner interface{ Scan(...any) error }

func scanRun(row rowScanner) (tengen.Run, error) {
	var run tengen.Run
	var testJSON, reasonsJSON []byte
	var submitted, start, end int64
	if err := row.Scan(&run.ID, &testJSON, &run.State, &submitted, &start, &end, &run.Degraded, &reasonsJSON); err != nil {
		return run, err
	}
	if err := json.Unmarshal(testJSON, &run.Test); err != nil {
		return run, err
	}
	if err := json.Unmarshal(reasonsJSON, &run.Reasons); err != nil {
		return run, err
	}
	run.SubmittedAt = fromUnixNano(submitted)
	run.StartAt = fromUnixNano(start)
	run.EndAt = fromUnixNano(end)
	return run, nil
}

type Assignment struct {
	ID         string
	RunID      string
	AgentID    string
	SessionID  string
	Assignment model.Assignment
	LastSeq    uint64
	Final      bool
	Metrics    model.MetricPayload
}

func (s *Store) CreateAssignments(ctx context.Context, assignments []Assignment) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, assignment := range assignments {
		data, err := json.Marshal(assignment.Assignment)
		if err != nil {
			return err
		}
		metricsJSON, err := json.Marshal(assignment.Metrics)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO assignments(id,run_id,agent_id,session_id,assignment_json,last_sequence,final,metrics_json) VALUES(?,?,?,?,?,?,?,?)`,
			assignment.ID, assignment.RunID, assignment.AgentID, assignment.SessionID, data, assignment.LastSeq, assignment.Final, metricsJSON); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Assignments(ctx context.Context, runID string) ([]Assignment, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,run_id,agent_id,session_id,assignment_json,last_sequence,final,metrics_json FROM assignments WHERE run_id=? ORDER BY agent_id`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Assignment
	for rows.Next() {
		var assignment Assignment
		var assignmentJSON, metricsJSON []byte
		if err := rows.Scan(&assignment.ID, &assignment.RunID, &assignment.AgentID, &assignment.SessionID, &assignmentJSON, &assignment.LastSeq, &assignment.Final, &metricsJSON); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(assignmentJSON, &assignment.Assignment); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(metricsJSON, &assignment.Metrics); err != nil {
			return nil, err
		}
		result = append(result, assignment)
	}
	return result, rows.Err()
}

var (
	ErrFinalized  = errors.New("store: run is finalized")
	ErrOutOfOrder = errors.New("store: metric batch is out of order")
)

// ApplyBatch merges a metric delta and advances its sequence atomically. A
// replay of an already committed sequence is accepted without merging again.
func (s *Store) ApplyBatch(ctx context.Context, runID, assignmentID string, sequence uint64, final bool, payload model.MetricPayload) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var state tengen.State
	if err := tx.QueryRowContext(ctx, `SELECT state FROM runs WHERE id=?`, runID).Scan(&state); err != nil {
		return false, err
	}
	if state.Terminal() {
		return false, ErrFinalized
	}
	var last uint64
	var existingJSON []byte
	var alreadyFinal bool
	if err := tx.QueryRowContext(ctx, `SELECT last_sequence,final,metrics_json FROM assignments WHERE id=? AND run_id=?`, assignmentID, runID).Scan(&last, &alreadyFinal, &existingJSON); err != nil {
		return false, err
	}
	if sequence <= last {
		return true, tx.Commit()
	}
	if sequence != last+1 || alreadyFinal {
		return false, ErrOutOfOrder
	}
	var existing model.MetricPayload
	if err := json.Unmarshal(existingJSON, &existing); err != nil {
		return false, err
	}
	if err := existing.Merge(payload); err != nil {
		return false, err
	}
	mergedJSON, err := json.Marshal(existing)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE assignments SET last_sequence=?,final=?,metrics_json=? WHERE id=?`, sequence, final, mergedJSON, assignmentID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) SaveSummary(ctx context.Context, run tengen.Run, summary tengen.Summary) error {
	data, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	reasons, err := json.Marshal(run.Reasons)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE runs SET state=?,end_ns=?,degraded=?,reasons_json=?,summary_json=?,updated_ns=? WHERE id=?`,
		run.State, unixNano(run.EndAt), run.Degraded, reasons, data, time.Now().UnixNano(), run.ID)
	if err != nil {
		return err
	}
	return requireChanged(result, "run", run.ID)
}

func (s *Store) Summary(ctx context.Context, runID string) (tengen.Summary, error) {
	var data []byte
	if err := s.db.QueryRowContext(ctx, `SELECT summary_json FROM runs WHERE id=?`, runID).Scan(&data); err != nil {
		return tengen.Summary{}, err
	}
	if len(data) == 0 {
		return tengen.Summary{}, sql.ErrNoRows
	}
	var summary tengen.Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return summary, err
	}
	return summary, nil
}

func (s *Store) AppendEvent(ctx context.Context, runID, kind, message string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO events(run_id,at_ns,kind,message) VALUES(?,?,?,?)`, runID, time.Now().UnixNano(), kind, message)
	return err
}

func requireChanged(result sql.Result, kind, id string) error {
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("store: %s %q not found", kind, id)
	}
	return nil
}

func unixNano(value time.Time) int64 {
	if value.IsZero() {
		return 0
	}
	return value.UnixNano()
}

func fromUnixNano(value int64) time.Time {
	if value == 0 {
		return time.Time{}
	}
	return time.Unix(0, value).UTC()
}
