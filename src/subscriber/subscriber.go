package subscriber

// An import block lists the packages this file uses. Standard-library packages
// are imported by path ("fmt", "os"); our own packages are imported as
// "<module>/<dir>", e.g. "cc/common" (module name comes from src/go.mod).
// Go refuses to compile if an import is unused.
import (
	"fmt"
	"os"
)

// Run starts the subscriber role. Identifiers starting with an uppercase letter are
// exported (visible to other packages, like main); lowercase ones are private
// to the package. Go has no exceptions: failures are returned as a value of
// the built-in "error" interface, and nil means success.
//
// Stub: prints the started line and returns. No protocol logic yet.
func Run(id, configPath string) error {
	fmt.Fprintf(os.Stderr, "subscriber %s started\n", id)
	return nil
}
