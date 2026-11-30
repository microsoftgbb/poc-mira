package health

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

type probeReadiness struct {
	ready bool
}

func (r *probeReadiness) Ready() bool { return r.ready }

func TestConnectivityProbeFailsDuringDisconnectAndRecovers(t *testing.T) {
	readiness := &probeReadiness{}
	server := New(":0", readiness, nil, slog.Default())

	for _, ready := range []bool{false, true, false, true} {
		readiness.ready = ready
		expected := http.StatusServiceUnavailable
		if ready {
			expected = http.StatusOK
		}
		for path, status := range map[string]int{
			"/healthz": http.StatusOK,
			"/readyz":  expected,
		} {
			response := httptest.NewRecorder()
			server.srv.Handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			if response.Code != status {
				t.Fatalf("ready=%t %s status=%d, want %d", ready, path, response.Code, status)
			}
		}
	}
}

func TestConnectivityProbeKeepsFailingUntilRecovery(t *testing.T) {
	readiness := &probeReadiness{}
	server := New(":0", readiness, nil, slog.Default())

	for attempt := 1; attempt <= 5; attempt++ {
		response := httptest.NewRecorder()
		server.srv.Handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("probe %d status=%d, want 503", attempt, response.Code)
		}
	}

	readiness.ready = true
	response := httptest.NewRecorder()
	server.srv.Handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("recovery status=%d, want 200", response.Code)
	}
}
