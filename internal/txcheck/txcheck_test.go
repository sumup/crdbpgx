//go:build goexperiment.vetfiles

package txcheck_test

import (
	"os/exec"
	"strings"
	"testing"
)

func TestAnalyzer(t *testing.T) {
	t.Run("accepts transaction calls and independent handles", func(t *testing.T) {
		out, err := exec.CommandContext(t.Context(), "go", "test", "./testdata/valid").CombinedOutput()
		if err != nil {
			t.Fatalf("go test: %v\n%s", err, out)
		}
	})
	t.Run("reports unsafe callback operations", func(t *testing.T) {
		out, err := exec.CommandContext(t.Context(), "go", "test", "./testdata/invalid").CombinedOutput()
		if err == nil {
			t.Fatal("expected diagnostics")
		}
		if got := strings.Count(string(out), "use the transaction callback argument"); got != 3 {
			t.Errorf("got %d diagnostics for use the transaction callback argument, want 3:\n%s", got, out)
		}
		if got := strings.Count(string(out), "transaction callback must not call Commit"); got != 1 {
			t.Errorf("got %d diagnostics for transaction callback must not call Commit, want 1:\n%s", got, out)
		}
		if got := strings.Count(string(out), "transaction callback must not call Rollback"); got != 1 {
			t.Errorf("got %d diagnostics for transaction callback must not call Rollback, want 1:\n%s", got, out)
		}
		if got := strings.Count(string(out), "create a fresh batch"); got != 1 {
			t.Errorf("got %d diagnostics for create a fresh batch, want 1:\n%s", got, out)
		}
	})
}
