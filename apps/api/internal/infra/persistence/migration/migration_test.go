package migration

import (
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestIsConcurrentMigrationErrorRecognizesExistingTable(t *testing.T) {
	err := &mysql.MySQLError{Number: 1050, Message: "Table 'account' already exists"}

	if !isConcurrentMigrationError(err) {
		t.Fatal("expected concurrent table creation error to be retried")
	}
}
