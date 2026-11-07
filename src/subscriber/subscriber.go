package subscriber

import (
	"fmt"
	"os"
)

// Run starts the subscriber role; still a stub that prints a line and returns.
func Run(id, configPath string) error {
	fmt.Fprintf(os.Stderr, "subscriber %s started\n", id)
	return nil
}
