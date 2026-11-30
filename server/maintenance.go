package server

import (
	"fmt"
	"log"
	"runtime/debug"
)

// runMaintenance isolates an individual maintenance operation so the caller can
// retain failed work or proceed on its next tick.
func runMaintenance(name string, run func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Printf("[%s] panic (%T)\n%s", name, recovered, debug.Stack())
			err = fmt.Errorf("%s panicked", name)
		}
	}()
	return run()
}
