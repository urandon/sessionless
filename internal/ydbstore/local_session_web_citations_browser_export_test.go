//go:build sessionless_search_offline

package ydbstore_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// Export only public HTTP bodies from the controlled producer fixture. Never
// dump headers, cookies, replay inputs, private payloads or credentials.
func exportProducedCitationBrowserBundle(t *testing.T, history, refreshed, denied *httptest.ResponseRecorder) {
	t.Helper()
	dir := os.Getenv("SESSIONLESS_CITATION_BROWSER_BUNDLE")
	if dir == "" {
		return
	}
	if !filepath.IsAbs(dir) {
		t.Fatal("citation browser bundle requires an absolute output directory")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal("open citation browser bundle directory:", err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error("close citation browser bundle directory:", err)
		}
	}()
	for _, response := range []struct {
		name   string
		status int
		record *httptest.ResponseRecorder
	}{
		{"history.json", http.StatusOK, history},
		{"refreshed.json", http.StatusOK, refreshed},
		{"denied.json", http.StatusUnauthorized, denied},
	} {
		body := response.record.Body.Bytes()
		if response.record.Code != response.status || len(body) == 0 || len(body) > 64<<10 {
			t.Fatalf("invalid public browser response %s: status=%d bytes=%d", response.name, response.record.Code, len(body))
		}
		file, err := root.OpenFile(response.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatalf("create browser response %s: %v", response.name, err)
		}
		_, writeErr := file.Write(body)
		if err := errors.Join(writeErr, file.Close()); err != nil {
			t.Fatalf("write browser response %s: %v", response.name, err)
		}
	}
}
