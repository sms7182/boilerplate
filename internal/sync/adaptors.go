package sync

import "github.com/your-org/go-boilerplate/internal/database"

type MySqlAdaptor struct {
	db *database.Client
}
