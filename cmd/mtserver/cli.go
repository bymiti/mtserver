package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	goruntime "runtime"
	"runtime/debug"
	"strconv"
	"syscall"
	"time"
)

// version is the version of a release build, set with
// -ldflags "-X main.version=...". It is empty in other builds.
var version string

// healthTimeout bounds one health check.
const healthTimeout = 3 * time.Second

const usage = `Usage: mtserver [command]

Without a command, mtserver runs the server core.

Commands:
  supervise   run a core, and replace it with a new one on SIGHUP
  health      check that the server on this machine answers; exit 1 if not
  version     print the version
  help        print this text

The server is configured through MTSERVER_ environment variables.
`

// runCLI carries out the command line args, without the program name, and
// returns the exit code: 0 on success, 1 when the command fails, and 2
// when args is not a command line mtserver knows.
func runCLI(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	serve := runUntilSignal
	switch {
	case len(args) == 0:
	case len(args) > 1:
		return usageError(stderr, fmt.Sprintf("unexpected argument %q", args[1]))
	case command == "supervise":
		serve = superviseUntilSignal
	case command == "health":
		if err := checkHealth(context.Background(), getenv(envWSAddr)); err != nil {
			_, _ = fmt.Fprintln(stderr, "mtserver health:", err)
			return 1
		}
		return 0
	case command == "version", command == "--version", command == "-version":
		_, _ = fmt.Fprintf(stdout, "mtserver %s %s\n", buildVersion(), goruntime.Version())
		return 0
	case command == "help", command == "--help", command == "-h":
		_, _ = io.WriteString(stdout, usage)
		return 0
	default:
		return usageError(stderr, fmt.Sprintf("unknown command %q", command))
	}

	level, err := logLevel(getenv)
	logger := newLogger(stderr, level)
	if err == nil {
		err = serve(getenv, logger)
	}
	if err != nil {
		logger.Error("mtserver stopped", "err", err)
		return 1
	}
	return 0
}

// usageError reports a command line mtserver does not know.
func usageError(stderr io.Writer, text string) int {
	_, _ = fmt.Fprintf(stderr, "mtserver: %s\n\n%s", text, usage)
	return 2
}

func newLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level}))
}

// runUntilSignal runs the server until SIGINT or SIGTERM.
func runUntilSignal(getenv func(string) string, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, getenv, logger, nil)
}

// buildVersion returns the version of the running program.
func buildVersion() string {
	info, _ := debug.ReadBuildInfo()
	return versionFrom(version, info)
}

// versionFrom returns the version a release build was given, the module
// version Go recorded in info when there is none, or else "devel", with
// the short revision the program was built from when it is known. info may
// be nil.
func versionFrom(release string, info *debug.BuildInfo) string {
	if release != "" {
		return release
	}
	if info == nil {
		return "devel"
	}
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return "devel-" + s.Value[:min(len(s.Value), 12)]
		}
	}
	return "devel"
}

// checkHealth asks the server listening for WebSocket clients at wsAddr,
// as healthURL reads it, whether it is up.
func checkHealth(ctx context.Context, wsAddr string) error {
	ctx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()
	target, err := healthURL(ctx, wsAddr)
	if err != nil {
		return fmt.Errorf("%s: %w", envWSAddr, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	if err != nil {
		return err
	}
	// A transport of its own goes straight to the server, whatever proxy
	// the environment names.
	client := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.New("the server answered " + resp.Status)
	}
	return nil
}

// healthURL returns the URL to ask for the health of the server that
// listens at wsAddr, or at the default address when wsAddr is empty. An
// address that listens on every interface is asked on the loopback one.
// The port may be a service name, as a listen address allows.
func healthURL(ctx context.Context, wsAddr string) (string, error) {
	if wsAddr == "" {
		wsAddr = defaultWSAddr
	}
	host, service, err := net.SplitHostPort(wsAddr)
	if err != nil {
		return "", err
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "tcp", service)
	if err != nil {
		return "", err
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	target := url.URL{Scheme: "http", Host: net.JoinHostPort(host, strconv.Itoa(port)), Path: "/healthz"}
	return target.String(), nil
}
