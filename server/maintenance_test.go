package server

import (
	"errors"
	"testing"
)

func TestRunMaintenanceRecoversIndividualOperation(t *testing.T) {
	err := runMaintenance("fixture maintenance", func() error { panic("fixture panic") })
	if err == nil {
		t.Fatal("panicking operation did not report a failure")
	}
	next := errors.New("subsequent operation")
	if err := runMaintenance("fixture maintenance", func() error { return next }); !errors.Is(err, next) {
		t.Fatalf("subsequent operation returned %v", err)
	}
}
