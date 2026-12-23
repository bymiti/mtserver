package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	goruntime "runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestCLIPrintsAndExits(t *testing.T) {
	versionLine := "mtserver " + buildVersion() + " " + goruntime.Version() + "\n"
	for _, tc := range []struct {
		args   []string
		code   int
		stdout string
		stderr string // the start of stderr, which ends with the usage; empty means nothing
	}{
		{args: []string{"version"}, stdout: versionLine},
		{args: []string{"--version"}, stdout: versionLine},
		{args: []string{"-version"}, stdout: versionLine},
		{args: []string{"help"}, stdout: usage},
		{args: []string{"--help"}, stdout: usage},
		{args: []string{"-h"}, stdout: usage},
		{args: []string{"suprvise"}, code: 2, stderr: `mtserver: unknown command "suprvise"`},
		{args: []string{"--bogus"}, code: 2, stderr: `mtserver: unknown command "--bogus"`},
		{args: []string{""}, code: 2, stderr: `mtserver: unknown command ""`},
		{args: []string{"supervise", "now"}, code: 2, stderr: `mtserver: unexpected argument "now"`},
		{args: []string{"health", "-v"}, code: 2, stderr: `mtserver: unexpected argument "-v"`},
		{args: []string{"version", "help"}, code: 2, stderr: `mtserver: unexpected argument "help"`},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			// None of these may get as far as reading the configuration.
			getenv := func(k string) string {
				t.Errorf("read %s", k)
				return ""
			}
			var stdout, stderr bytes.Buffer
			if code := runCLI(tc.args, getenv, &stdout, &stderr); code != tc.code {
				t.Errorf("exit code %d, want %d", code, tc.code)
			}
			if stdout.String() != tc.stdout {
				t.Errorf("stdout %q, want %q", stdout.String(), tc.stdout)
			}
			want := ""
			if tc.stderr != "" {
				want = tc.stderr + "\n\n" + usage
			}
			if stderr.String() != want {
				t.Errorf("stderr %q, want %q", stderr.String(), want)
			}
		})
	}
}

// TestServingCommandsReadTheConfiguration checks that the core and the
// supervisor start from the environment and exit 1 when it is incomplete,
// and that a log level they do not know stops them first.
func TestServingCommandsReadTheConfiguration(t *testing.T) {
	for _, args := range [][]string{nil, {"supervise"}} {
		var stdout, stderr bytes.Buffer
		if code := runCLI(args, envMap(nil), &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), envPostgresURL) {
			t.Errorf("%q without a configuration: exit code %d, stderr %q", args, code, stderr.String())
		}
		stderr.Reset()
		code := runCLI(args, envMap(map[string]string{envLogLevel: "loud"}), &stdout, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), envLogLevel) || strings.Contains(stderr.String(), envPostgresURL) {
			t.Errorf("%q with a bad log level: exit code %d, stderr %q", args, code, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Errorf("%q wrote %q to stdout", args, stdout.String())
		}
	}
}

func TestLogLevel(t *testing.T) {
	for _, tc := range []struct{ value, logged string }{
		{"debug", "DEBUG INFO WARN ERROR"},
		{"", "INFO WARN ERROR"},
		{"info", "INFO WARN ERROR"},
		{"warn", "WARN ERROR"},
		{"error", "ERROR"},
	} {
		level, err := logLevel(envMap(map[string]string{envLogLevel: tc.value}))
		if err != nil {
			t.Errorf("level %q: %v", tc.value, err)
			continue
		}
		var out bytes.Buffer
		logger := newLogger(&out, level)
		logger.Debug("m")
		logger.Info("m")
		logger.Warn("m")
		logger.Error("m")
		var logged []string
		for line := range strings.Lines(out.String()) {
			_, rest, _ := strings.Cut(line, "level=")
			name, _, _ := strings.Cut(rest, " ")
			logged = append(logged, name)
		}
		if got := strings.Join(logged, " "); got != tc.logged {
			t.Errorf("level %q logged %q, want %q", tc.value, got, tc.logged)
		}
	}
	for _, v := range []string{"loud", "DEBUG", "info+2", " info"} {
		if _, err := logLevel(envMap(map[string]string{envLogLevel: v})); err == nil || !strings.Contains(err.Error(), envLogLevel) {
			t.Errorf("level %q got %v, want an error naming %s", v, err, envLogLevel)
		}
	}
}

func TestVersionFrom(t *testing.T) {
	info := func(module, revision string) *debug.BuildInfo {
		bi := &debug.BuildInfo{Main: debug.Module{Version: module}}
		if revision != "" {
			bi.Settings = []debug.BuildSetting{{Key: "vcs", Value: "git"}, {Key: "vcs.revision", Value: revision}}
		}
		return bi
	}
	const revision = "0123456789abcdef0123456789abcdef01234567"
	for _, tc := range []struct {
		release string
		info    *debug.BuildInfo
		want    string
	}{
		{"1.2.3", info("v1.0.0", revision), "1.2.3"},
		{"", info("v1.0.0", revision), "v1.0.0"},
		{"", info("(devel)", revision), "devel-0123456789ab"},
		{"", info("", "0123"), "devel-0123"},
		{"", info("(devel)", ""), "devel"},
		{"", nil, "devel"},
	} {
		if got := versionFrom(tc.release, tc.info); got != tc.want {
			t.Errorf("versionFrom(%q, %+v) = %q, want %q", tc.release, tc.info, got, tc.want)
		}
	}
}

// TestVersionSetAtBuildTime builds the program as the container image does
// and checks that it reports the version it was given.
func TestVersionSetAtBuildTime(t *testing.T) {
	bin := t.TempDir() + "/mtserver"
	build := exec.CommandContext(t.Context(), "go", "build", "-ldflags=-X main.version=1.2.3-test", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	out, err := exec.CommandContext(t.Context(), bin, "version").Output()
	if err != nil {
		t.Fatal(err)
	}
	if want := "mtserver 1.2.3-test " + goruntime.Version() + "\n"; string(out) != want {
		t.Fatalf("version printed %q, want %q", out, want)
	}
}

func TestHealth(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/healthz" {
			t.Errorf("asked %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(status)
	}))
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	health := func(addr string) (int, string) {
		var stderr bytes.Buffer
		code := runCLI([]string{"health"}, envMap(map[string]string{envWSAddr: addr}), io.Discard, &stderr)
		return code, stderr.String()
	}

	for _, a := range []string{addr, ":" + port, "0.0.0.0:" + port, "[::]:" + port} {
		if code, stderr := health(a); code != 0 || stderr != "" {
			t.Errorf("a healthy server at %s: exit code %d, stderr %q", a, code, stderr)
		}
	}
	for _, status = range []int{http.StatusServiceUnavailable, http.StatusFound, http.StatusNoContent} {
		if code, stderr := health(addr); code != 1 || !strings.Contains(stderr, http.StatusText(status)) {
			t.Errorf("a server answering %d: exit code %d, stderr %q", status, code, stderr)
		}
	}
	srv.Close()
	if code, stderr := health(addr); code != 1 || stderr == "" {
		t.Errorf("nothing listening: exit code %d, stderr %q", code, stderr)
	}
	if code, stderr := health("no-port"); code != 1 || !strings.Contains(stderr, envWSAddr) {
		t.Errorf("a bad address: exit code %d, stderr %q", code, stderr)
	}
}

func TestHealthURL(t *testing.T) {
	for _, tc := range []struct{ addr, want string }{
		{"", "http://127.0.0.1:7301/healthz"},
		{":17340", "http://127.0.0.1:17340/healthz"},
		{"0.0.0.0:17340", "http://127.0.0.1:17340/healthz"},
		{"[::]:17340", "http://127.0.0.1:17340/healthz"},
		{"[::1]:17340", "http://[::1]:17340/healthz"},
		{"192.0.2.1:17340", "http://192.0.2.1:17340/healthz"},
		// The server can listen on a named port, so it can be asked there.
		{":http", "http://127.0.0.1:80/healthz"},
	} {
		if got, err := healthURL(t.Context(), tc.addr); err != nil || got != tc.want {
			t.Errorf("healthURL(%q) = %q, %v, want %q", tc.addr, got, err, tc.want)
		}
	}
}
