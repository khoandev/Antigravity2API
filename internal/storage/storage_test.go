package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestLocalStorage verifies local file operations, atomic writes, directory listing and missing-entry errors.
func TestLocalStorage(t *testing.T) {
	if err := Init(""); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	first := filepath.Join(dir, "nested", "account.json")
	if err := Ensure(first); err != nil {
		t.Fatal(err)
	}
	info, err := Stat(filepath.Dir(first))
	if err != nil || !info.IsDir() {
		t.Fatalf("parent dir stat = %v, %v", info, err)
	}
	if err := WriteFile(first, []byte("v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(first, []byte("v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err := ReadFile(first)
	if err != nil || string(data) != "v2" {
		t.Fatalf("ReadFile = %q, %v", data, err)
	}
	info, err = Stat(first)
	if err != nil || info.Name() != "account.json" || info.Size() != 2 || info.ModTime().IsZero() {
		t.Fatalf("Stat = %+v, %v", info, err)
	}

	if err := MkdirAll(filepath.Join(dir, "nested", "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(filepath.Join(dir, "nested", "child", "one.json"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := ReadDir(filepath.Join(dir, "nested"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Name() != "account.json" || entries[1].Name() != "child" || !entries[1].IsDir() {
		t.Fatalf("ReadDir = %+v", entries)
	}

	if err := Remove(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Remove missing = %v", err)
	}
	if err := Remove(first); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFile(first); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadFile missing = %v", err)
	}
	if err := RemoveAll(filepath.Join(dir, "nested")); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadDir(filepath.Join(dir, "nested")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadDir removed = %v", err)
	}
}

// TestInvalidInitKeepsLocalBackend verifies a rejected URI does not switch to PostgreSQL.
func TestInvalidInitKeepsLocalBackend(t *testing.T) {
	if err := Init(""); err != nil {
		t.Fatal(err)
	}
	if err := InitWithSchema("mysql://user:server-secret@localhost/db", "test"); err == nil {
		t.Fatal("invalid URI accepted")
	}
	if Postgres() {
		t.Fatal("invalid URI left PostgreSQL backend active")
	}
}

// TestPostgresStorage exercises the PostgreSQL backend against TEST_POSTGRES_URI.
func TestPostgresStorage(t *testing.T) {
	uri := os.Getenv("TEST_POSTGRES_URI")
	if uri == "" {
		t.Skip("TEST_POSTGRES_URI not set")
	}
	schema := fmt.Sprintf("storage_test_%d", time.Now().UnixNano())
	if err := InitWithSchema(uri, schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if conn := Conn(); conn != nil {
			_, _ = conn.Exec(`DROP SCHEMA ` + pgx.Identifier{schema}.Sanitize() + ` CASCADE`)
		}
		_ = Close()
	})
	if !Postgres() || Conn() == nil {
		t.Fatal("PostgreSQL backend not active")
	}

	path := "state/nested/account.json"
	if err := WriteFile(path, []byte("v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Ensure("state/nested/other.json"); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAll("state/nested/child", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile("state/nested/child/one.json", []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(path, []byte("v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err := ReadFile(path)
	if err != nil || string(data) != "v2" {
		t.Fatalf("ReadFile = %q, %v", data, err)
	}
	info, err := Stat(path)
	if err != nil || info.Name() != "account.json" || info.Size() != 2 || info.ModTime().IsZero() {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	entries, err := ReadDir("state/nested")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Name() != "account.json" || entries[0].IsDir() || entries[1].Name() != "child" || !entries[1].IsDir() {
		t.Fatalf("ReadDir = %+v", entries)
	}
	if err := Remove("state/nested/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Remove missing = %v", err)
	}
	if err := Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFile(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadFile missing = %v", err)
	}
	if err := RemoveAll("state/nested"); err != nil {
		t.Fatal(err)
	}
	entries, err = ReadDir("state/nested")
	if err != nil || len(entries) != 0 {
		t.Fatalf("ReadDir removed = %+v, %v", entries, err)
	}
}
