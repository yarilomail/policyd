package limits

// The three drivers policyd supports, under the database/sql names of
// driverName.
import (
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)
