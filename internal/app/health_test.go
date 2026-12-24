package app

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/Mag1cFall/Antigravity2API/internal/requestdb"
	"github.com/Mag1cFall/Antigravity2API/internal/statedb"
)

func openHealthStores(t *testing.T) (*requestdb.Store, *statedb.DB) {
	t.Helper()
	ledger, err := requestdb.Open(filepath.Join(t.TempDir(), "requests.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	states, err := statedb.Open(filepath.Join(t.TempDir(), "states.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = states.Close() })
	return ledger, states
}

func healthResponse(t *testing.T, s *server) (int, string) {
	t.Helper()
	recorder := httptest.NewRecorder()
	s.health(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))
	if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", contentType)
	}
	return recorder.Code, recorder.Body.String()
}

// TestHealthChecksDatabases verifies that /health reports ok only while both databases answer.
func TestHealthChecksDatabases(t *testing.T) {
	t.Run("both databases answer", func(t *testing.T) {
		ledger, states := openHealthStores(t)
		s := &server{ledger: ledger, states: states}
		if status, body := healthResponse(t, s); status != http.StatusOK || body != `{"status":"ok"}` {
			t.Fatalf("got %d %s", status, body)
		}
	})

	t.Run("ledger database down", func(t *testing.T) {
		ledger, states := openHealthStores(t)
		if err := ledger.Close(); err != nil {
			t.Fatal(err)
		}
		s := &server{ledger: ledger, states: states}
		if status, body := healthResponse(t, s); status != http.StatusServiceUnavailable || body != `{"status":"error"}` {
			t.Fatalf("got %d %s", status, body)
		}
	})

	t.Run("state database down", func(t *testing.T) {
		ledger, states := openHealthStores(t)
		if err := states.Close(); err != nil {
			t.Fatal(err)
		}
		s := &server{ledger: ledger, states: states}
		if status, body := healthResponse(t, s); status != http.StatusServiceUnavailable || body != `{"status":"error"}` {
			t.Fatalf("got %d %s", status, body)
		}
	})
}
