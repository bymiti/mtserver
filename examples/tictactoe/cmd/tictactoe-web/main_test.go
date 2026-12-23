package main

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const repoRoot = "../../../.."

func startServer(t *testing.T) *httptest.Server {
	t.Helper()
	h, err := newHandler(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

// answer is what the server answered a request with.
type answer struct {
	status int
	header http.Header
	body   string
}

// get requests target as it is written, which net/http's client would tidy.
func get(t *testing.T, srv *httptest.Server, target string) answer {
	t.Helper()
	var d net.Dialer
	c, err := d.DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := io.WriteString(c, "GET "+target+" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	return answer{resp.StatusCode, resp.Header, string(body)}
}

func readRepo(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(name)))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestServesPageAndClient gets the page's files and every file of the
// client, with the types a browser insists on for modules and styles.
func TestServesPageAndClient(t *testing.T) {
	srv := startServer(t)
	files := map[string]string{
		"/":          "examples/tictactoe/web/index.html",
		"/main.js":   "examples/tictactoe/web/main.js",
		"/style.css": "examples/tictactoe/web/style.css",
	}
	sources, err := filepath.Glob(filepath.Join(repoRoot, "sdk", "js", "src", "*.js"))
	if err != nil || len(sources) == 0 {
		t.Fatalf("found no client sources: %v", err)
	}
	for _, s := range sources {
		files["/sdk/"+filepath.Base(s)] = "sdk/js/src/" + filepath.Base(s)
	}
	types := map[string]string{".html": "text/html", ".js": "text/javascript", ".css": "text/css"}
	for target, name := range files {
		a := get(t, srv, target)
		if a.status != http.StatusOK || a.body != readRepo(t, name) {
			t.Errorf("GET %s: status %d and %d bytes, want %s", target, a.status, len(a.body), name)
		}
		if got, want := a.header.Get("Content-Type"), types[filepath.Ext(name)]; !strings.HasPrefix(got, want) {
			t.Errorf("GET %s: type %q, want %q", target, got, want)
		}
	}
}

// TestServesNothingElse asks for folders and for files outside the two
// that are served, in the ways that could slip past a careless check.
func TestServesNothingElse(t *testing.T) {
	srv := startServer(t)
	for _, target := range []string{
		"/sdk/",
		"/sdk",
		"/sdk/../package.json",
		"/sdk/..%2fpackage.json",
		"/sdk/%2e%2e/package.json",
		"/sdk//../../package.json",
		"/sdk/..%5cpackage.json",
		"/sdk/package.json",
		"/package.json",
		"/../tictactoe.go",
		"/%2e%2e/tictactoe.go",
		"/..%2ftictactoe.go",
		"/../../../go.mod",
		"/go.mod",
		"/cmd/tictactoe-web/main.go",
	} {
		a := get(t, srv, target)
		// The server may point to the tidied path, which must have nothing.
		for range 3 {
			next := a.header.Get("Location")
			if next == "" {
				break
			}
			a = get(t, srv, next)
		}
		if a.status != http.StatusNotFound && a.status != http.StatusBadRequest {
			t.Errorf("GET %s ended with status %d: %.80q", target, a.status, a.body)
		}
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST / got status %d, want 405", resp.StatusCode)
	}
}

// TestPageLoadsNothingFromOutside checks that the page names no other site,
// so it works offline and tells no one that it was opened.
func TestPageLoadsNothingFromOutside(t *testing.T) {
	outside := regexp.MustCompile(`https?:|["'(]//`)
	for _, name := range []string{"index.html", "main.js", "style.css"} {
		if found := outside.FindString(readRepo(t, "examples/tictactoe/web/"+name)); found != "" {
			t.Errorf("%s refers to another site: %q", name, found)
		}
	}
}

func TestWrongRoot(t *testing.T) {
	if _, err := newHandler(t.TempDir()); err == nil || !strings.Contains(err.Error(), "-root") {
		t.Fatalf("got %v, want an error that names -root", err)
	}
}

func TestPageHost(t *testing.T) {
	for addr, want := range map[string]string{
		"127.0.0.1:8080":   "localhost:8080",
		":9000":            "localhost:9000",
		"0.0.0.0:9000":     "localhost:9000",
		"[::1]:9000":       "localhost:9000",
		"192.0.2.7:80":     "192.0.2.7:80",
		"game.example:443": "game.example:443",
	} {
		if got := pageHost(addr); got != want {
			t.Errorf("pageHost(%q) = %q, want %q", addr, got, want)
		}
	}
}
