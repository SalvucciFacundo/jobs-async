package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func get(t *testing.T, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	h.ServeHTTP(rec, req)
	return rec
}

func TestHandlerServesIndex(t *testing.T) {
	rec := get(t, Handler(), "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "<title>jobs-async</title>") {
		t.Errorf("index body missing title, got %q", rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", ct)
	}
}

func TestHandlerServesExplicitIndexPath(t *testing.T) {
	// http.FileServer canonically redirects /index.html to the parent
	// directory ("/"); a browser follows it and loads the shell.
	rec := get(t, Handler(), "/index.html")
	if rec.Code != http.StatusMovedPermanently {
		t.Fatalf("GET /index.html = %d, want 301", rec.Code)
	}
	if loc := rec.Header().Get("Location"); loc != "./" && loc != "/" {
		t.Errorf("redirect Location = %q, want /", loc)
	}
}

func TestHandlerFallsBackToIndexForSPARoutes(t *testing.T) {
	h := Handler()
	for _, target := range []string{"/dashboard", "/jobs/abc-123", "/deep/nested/route"} {
		rec := get(t, h, target)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200 (SPA fallback)", target, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "<title>jobs-async</title>") {
			t.Errorf("GET %s did not fall back to index.html, got %q", target, rec.Body.String())
		}
	}
}

func TestHandlerMissingAssetReturns404(t *testing.T) {
	rec := get(t, Handler(), "/assets/app.js")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /assets/app.js = %d, want 404", rec.Code)
	}
}
