package evidence

import (
	"os"
	"testing"

	"github.com/Alexander4731/Vestrail/db"
	"github.com/Alexander4731/Vestrail/internal/testutil"
)

func TestMain(m *testing.M) {
	dsn, _, _ := db.DSN()
	os.Exit(testutil.RunPostgresSuite(dsn, m.Run))
}
