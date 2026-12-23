package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestSettingsAreDocumented checks that the tables of settings in the
// documentation list the variables the command reads, and no others.
func TestSettingsAreDocumented(t *testing.T) {
	docs := filepath.Join("..", "..", "docs")
	page, err := os.ReadFile(filepath.Join(docs, "getting-started.md"))
	if err != nil {
		t.Fatal(err)
	}
	documented := make(map[string]bool)
	for _, row := range regexp.MustCompile("(?m)^\\| `(MTSERVER_[A-Z_]+)` \\|").FindAllSubmatch(page, -1) {
		documented[string(row[1])] = true
	}

	names := settingNames(t)
	if !names[envPostgresURL] || !names[envWASMMemoryMB] {
		t.Fatalf("the constants found, %v, lack some that config.go has", slices.Sorted(maps.Keys(names)))
	}
	// The supervisor sets this one, so it is described with core updates.
	delete(names, envTakeOver)
	updates, err := os.ReadFile(filepath.Join(docs, "updates.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(updates), envTakeOver) {
		t.Errorf("docs/updates.md does not mention %s", envTakeOver)
	}

	for _, name := range slices.Sorted(maps.Keys(names)) {
		if !documented[name] {
			t.Errorf("no table in docs/getting-started.md has a row for %s", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(documented)) {
		if !names[name] {
			t.Errorf("docs/getting-started.md lists %s, which the command does not read", name)
		}
	}
}

// settingNames returns the names of environment variables that the
// command's source, without its tests, holds as string literals.
func settingNames(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	variable := regexp.MustCompile(`^MTSERVER_[A-Z_]+$`)
	names := make(map[string]bool)
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if s, err := strconv.Unquote(lit.Value); err == nil && variable.MatchString(s) {
					names[s] = true
				}
			}
			return true
		})
	}
	return names
}
