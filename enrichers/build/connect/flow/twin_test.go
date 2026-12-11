package flow

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBentoTwin: enrichers/build/bento/flow is this package for Bento; the files are the same but
// for the import paths and the package doc's pointer to the other one (core.go differs: probeCore).
func TestBentoTwin(t *testing.T) {
	files, _ := filepath.Glob("*.go")
	n := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "core.go" { // core.go: per runtime
			continue
		}
		n++
		ours, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		twin, err := os.ReadFile(filepath.Join("..", "..", "bento", "flow", f))
		if err != nil {
			t.Fatalf("bento twin: %v", err)
		}
		want := strings.NewReplacer(
			"github.com/redpanda-data/benthos/v4/public/", "github.com/warpstreamlabs/bento/public/",
			"// enrichers/build/bento/flow is the same package for Bento:", "// enrichers/build/connect/flow is the same package for Redpanda Connect:",
		).Replace(string(ours))
		if string(twin) != want {
			t.Errorf("enrichers/build/bento/flow/%s is not enrichers/build/connect/flow/%s with Bento's import paths", f, f)
		}
	}
	if n == 0 {
		t.Fatal("no files")
	}
}
