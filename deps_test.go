package timeshim_test

import (
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

// TestDependencies checks that every package, tests included, depends on
// the standard library, golang.org/x/sys and this module alone.
func TestDependencies(t *testing.T) {
	if runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("cannot run the go command")
	}
	goCmd, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command")
	}
	const format = "{{if not .Standard}}{{.ImportPath}}\t{{with .Module}}{{.Main}}\t{{.Path}}{{end}}{{end}}"
	out, err := exec.CommandContext(t.Context(), goCmd, "list", "-deps", "-test", "-f", format, "./...").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for line := range strings.Lines(string(out)) {
		path, owner, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if path != "" && (!ok || !allowedModule(owner)) {
			t.Errorf("unexpected dependency: %s", path)
		}
	}
}

const modulePath = "github.com/djylb/timeshim"

func allowedModule(owner string) bool {
	return owner == "true\t"+modulePath || owner == "false\tgolang.org/x/sys"
}

func TestSimilarModuleNames(t *testing.T) {
	for _, suffix := range []string{"_extra", ".other", "/nested"} {
		if allowedModule("true\t" + modulePath + suffix) {
			t.Error(suffix)
		}
	}
}
