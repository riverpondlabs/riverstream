package riverstream_test

import (
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

// TestDependencyDirection keeps the layers pointing the way ARCHITECTURE.md
// says they do. It reads the module's import graph from the Go tool, so a
// new import that crosses a boundary is caught here rather than in review.
func TestDependencyDirection(t *testing.T) {
	type pkg struct {
		ImportPath string
		Imports    []string
	}
	out, err := exec.Command("go", "list", "-json", "./...").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	forbidden := map[string][]string{
		"github.com/riverpondlabs/riverstream/domain": {
			"github.com/riverpondlabs/riverstream/engine",
			"github.com/riverpondlabs/riverstream/store",
			"github.com/riverpondlabs/riverstream/protocol",
			"github.com/riverpondlabs/riverstream/auth",
		},
		"github.com/riverpondlabs/riverstream/store": {
			"github.com/riverpondlabs/riverstream/engine",
			"github.com/riverpondlabs/riverstream/protocol",
			"github.com/riverpondlabs/riverstream/auth",
			"github.com/riverpondlabs/riverstream/config",
		},
		"github.com/riverpondlabs/riverstream/engine": {
			"github.com/riverpondlabs/riverstream/protocol",
			"github.com/riverpondlabs/riverstream/auth",
			"github.com/riverpondlabs/riverstream/config",
		},
		"github.com/riverpondlabs/riverstream/protocol": {
			"github.com/riverpondlabs/riverstream/engine",
			"github.com/riverpondlabs/riverstream/store",
			"github.com/riverpondlabs/riverstream/auth",
			"github.com/riverpondlabs/riverstream/config",
		},
		"github.com/riverpondlabs/riverstream/auth": {
			"github.com/riverpondlabs/riverstream/protocol",
			"github.com/riverpondlabs/riverstream/engine",
		},
	}
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for dec.More() {
		var p pkg
		if err := dec.Decode(&p); err != nil {
			t.Fatalf("decode go list: %v", err)
		}
		for _, bad := range forbidden[p.ImportPath] {
			for _, imported := range p.Imports {
				if imported == bad {
					t.Errorf("%s imports %s, which crosses the boundary", p.ImportPath, bad)
				}
			}
		}
	}
}
