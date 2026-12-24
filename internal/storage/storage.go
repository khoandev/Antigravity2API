// Package storage keeps state files on the local filesystem or in PostgreSQL.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Mag1cFall/Antigravity2API/internal/robustio"
	"github.com/Mag1cFall/Antigravity2API/internal/sqlconn"
)

// DefaultSchema is the PostgreSQL schema holding every state table.
const DefaultSchema = "antigravity2api"

const (
	opTimeout          = 15 * time.Second
	schemaAdvisoryLock = 0x616e746967726176
)

// backend implements the state file operations for one storage mode.
type backend interface {
	Ensure(path string) error
	ReadFile(path string) ([]byte, error)
	WriteFile(path string, data []byte, perm fs.FileMode) error
	Stat(path string) (fs.FileInfo, error)
	ReadDir(path string) ([]fs.DirEntry, error)
	Remove(path string) error
	RemoveAll(path string) error
	MkdirAll(path string, perm fs.FileMode) error
}

var (
	mu             sync.RWMutex
	activeBackend  backend = localBackend{}
	sharedConn     *sqlconn.Conn
	sharedPostgres bool
)

// Init initializes state storage. An empty URI keeps the local filesystem backend.
func Init(uri string) error {
	return InitWithSchema(uri, DefaultSchema)
}

// InitWithSchema initializes state storage with an explicit PostgreSQL schema.
func InitWithSchema(uri, schema string) error {
	uri = strings.TrimSpace(uri)
	if uri == "" {
		return Close()
	}
	schema = strings.TrimSpace(schema)
	if schema == "" {
		schema = DefaultSchema
	}
	parsed, err := url.Parse(uri)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		return errors.New("POSTGRES_URI must be a valid postgres:// or postgresql:// URI")
	}
	config, err := pgx.ParseConfig(uri)
	if err != nil {
		return errors.New("POSTGRES_URI is not a valid PostgreSQL connection string")
	}
	if config.RuntimeParams == nil {
		config.RuntimeParams = map[string]string{}
	}
	config.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	secrets := uriSecrets(parsed)

	db := sql.OpenDB(stdlib.GetConnector(*config))
	db.SetMaxOpenConns(4)
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return maskError(fmt.Errorf("connect PostgreSQL: %w", err), secrets)
	}
	if err := createSchema(ctx, db, schema); err != nil {
		_ = db.Close()
		return maskError(fmt.Errorf("initialize PostgreSQL schema: %w", err), secrets)
	}

	wrapped := sqlconn.NewPostgres(db, true)
	next := &postgresBackend{conn: wrapped, secrets: secrets}
	mu.Lock()
	previous := sharedConn
	sharedConn = wrapped
	sharedPostgres = true
	activeBackend = next
	mu.Unlock()
	if previous != nil {
		_ = previous.Close()
	}
	return nil
}

// Close closes the PostgreSQL pool and restores the local filesystem backend.
func Close() error {
	mu.Lock()
	previous := sharedConn
	sharedConn = nil
	sharedPostgres = false
	activeBackend = localBackend{}
	mu.Unlock()
	if previous != nil {
		return previous.Close()
	}
	return nil
}

// Postgres reports whether state storage currently uses PostgreSQL.
func Postgres() bool {
	mu.RLock()
	defer mu.RUnlock()
	return sharedPostgres
}

// Conn returns the shared PostgreSQL connection wrapper, or nil in local mode.
func Conn() *sqlconn.Conn {
	mu.RLock()
	defer mu.RUnlock()
	return sharedConn
}

// ApplyDDL runs DDL statements in one transaction guarded by the schema advisory lock.
func ApplyDDL(statements ...string) error {
	conn := Conn()
	if conn == nil {
		return errors.New("PostgreSQL storage is not initialized")
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaAdvisoryLock); err != nil {
		_ = tx.Rollback()
		return err
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func createSchema(ctx context.Context, db *sql.DB, schema string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaAdvisoryLock); err != nil {
		_ = tx.Rollback()
		return err
	}
	create := []string{
		`CREATE SCHEMA IF NOT EXISTS ` + pgx.Identifier{schema}.Sanitize(),
		`CREATE TABLE IF NOT EXISTS state_files (path TEXT PRIMARY KEY, data BYTEA NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
	}
	for _, statement := range create {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// uriSecrets returns the password values embedded in a PostgreSQL URI.
func uriSecrets(parsed *url.URL) []string {
	var secrets []string
	if parsed.User != nil {
		if password, ok := parsed.User.Password(); ok && password != "" {
			secrets = append(secrets, password)
		}
	}
	if password := parsed.Query().Get("password"); password != "" {
		secrets = append(secrets, password)
	}
	return secrets
}

// maskError replaces accidental password occurrences in driver errors.
func maskError(err error, secrets []string) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	masked := text
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		for _, form := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret)} {
			masked = strings.ReplaceAll(masked, form, "***")
		}
	}
	if masked == text {
		return err
	}
	return errors.New(masked)
}

func current() backend {
	mu.RLock()
	defer mu.RUnlock()
	return activeBackend
}

// Ensure creates the parent directory of path when the backend requires one.
func Ensure(path string) error {
	return current().Ensure(path)
}

// ReadFile returns the content of path.
func ReadFile(path string) ([]byte, error) {
	return current().ReadFile(path)
}

// WriteFile atomically replaces path with data.
func WriteFile(path string, data []byte, perm fs.FileMode) error {
	return current().WriteFile(path, data, perm)
}

// Stat returns file metadata for path.
func Stat(path string) (fs.FileInfo, error) {
	return current().Stat(path)
}

// ReadDir lists the immediate children of path.
func ReadDir(path string) ([]fs.DirEntry, error) {
	return current().ReadDir(path)
}

// Remove deletes one file and fails when it does not exist.
func Remove(path string) error {
	return current().Remove(path)
}

// RemoveAll deletes path and every nested entry.
func RemoveAll(path string) error {
	return current().RemoveAll(path)
}

// MkdirAll creates path when the backend has directories.
func MkdirAll(path string, perm fs.FileMode) error {
	return current().MkdirAll(path, perm)
}

// stateInfo is the common metadata returned by Stat and ReadDir entries.
type stateInfo struct {
	name    string
	size    int64
	modTime time.Time
	dir     bool
}

func (info stateInfo) Name() string       { return info.name }
func (info stateInfo) Size() int64        { return info.size }
func (info stateInfo) ModTime() time.Time { return info.modTime }
func (info stateInfo) IsDir() bool        { return info.dir }
func (info stateInfo) Sys() any           { return nil }

func (info stateInfo) Mode() fs.FileMode {
	if info.dir {
		return fs.ModeDir | 0o755
	}
	return 0o644
}

type stateEntry struct {
	stateInfo
}

func (entry stateEntry) Type() fs.FileMode { return entry.Mode().Type() }

func (entry stateEntry) Info() (fs.FileInfo, error) {
	return entry.stateInfo, nil
}

type localBackend struct{}

func (localBackend) Ensure(path string) error {
	return os.MkdirAll(filepath.Dir(path), 0o700)
}

func (localBackend) ReadFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func (localBackend) WriteFile(path string, data []byte, perm fs.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if perm == 0 {
		perm = 0o600
	}
	temp, err := os.CreateTemp(dir, "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if err := temp.Chmod(perm); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return robustio.Rename(temp.Name(), path)
}

func (localBackend) Stat(path string) (fs.FileInfo, error) {
	return os.Stat(path)
}

func (localBackend) ReadDir(path string) ([]fs.DirEntry, error) {
	return os.ReadDir(path)
}

func (localBackend) Remove(path string) error {
	return os.Remove(path)
}

func (localBackend) RemoveAll(path string) error {
	return os.RemoveAll(path)
}

func (localBackend) MkdirAll(path string, perm fs.FileMode) error {
	if perm == 0 {
		perm = 0o700
	}
	return os.MkdirAll(path, perm)
}
