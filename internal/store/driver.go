package store

import (
	// Register the pure-Go SQLite driver in database/sql. This package owns
	// all SQLite access for the node, so the blank import lives here.
	_ "modernc.org/sqlite"
)
