package sqlconn

import (
	"database/sql"
	"testing"

	_ "modernc.org/sqlite"
)

// TestRewritePostgres converts placeholders outside quoted strings.
func TestRewritePostgres(t *testing.T) {
	query := `SELECT '?', "a?b", "it''s ?", ? FROM t WHERE x = ? AND y = 'a''b?'`
	want := `SELECT '?', "a?b", "it''s ?", $1 FROM t WHERE x = $2 AND y = 'a''b?'`
	if got := Rewrite(query, true); got != want {
		t.Fatalf("Rewrite = %q, want %q", got, want)
	}
	if got := Rewrite(query, false); got != query {
		t.Fatalf("SQLite Rewrite changed query: %q", got)
	}
}

// TestRewriteCounts placeholders sequentially across statements and quoted names.
func TestRewriteCounts(t *testing.T) {
	query := `INSERT INTO logs (message) VALUES ('why?') RETURNING id`
	if got := Rewrite(query, true); got != query {
		t.Fatalf("no-placeholder query changed: %q", got)
	}
	query = `INSERT INTO t (a, b) VALUES (?, ?)`
	if got := Rewrite(query, true); got != `INSERT INTO t (a, b) VALUES ($1, $2)` {
		t.Fatalf("Rewrite = %q", got)
	}
}

// TestCloseOwnership closes owned pools only.
func TestCloseOwnership(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	shared := NewSQLite(db, false)
	if shared.Postgres() {
		t.Fatal("SQLite connection reported PostgreSQL")
	}
	if err := shared.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("shared Close closed pool: %v", err)
	}
	owned := NewSQLite(db, true)
	if err := owned.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Ping(); err == nil {
		t.Fatal("owned Close left pool open")
	}

	pg, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	pgConn := NewPostgres(pg, false)
	if !pgConn.Postgres() {
		t.Fatal("PostgreSQL connection not detected")
	}
	if err := pgConn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pg.Close(); err != nil {
		t.Fatal(err)
	}
}
