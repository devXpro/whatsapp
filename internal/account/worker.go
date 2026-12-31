package account

import (
	"context"
	"time"
)

// WorkerParams is what the main process hands a person's worker at start, over the worker's socket (never argv or
// env). DataKey is the person's unwrapped 256-bit data key; the worker keeps it in RAM only.
type WorkerParams struct {
	Account string `json:"acc"`
	Person  string `json:"sub"`
	DataKey []byte `json:"data_key"`
	// DBURLFile is the file holding the Mongo connection URL (the hub's HUB_DB_URL_FILE).
	DBURLFile string `json:"db_url_file"`
	// DBName is the module's Mongo database.
	DBName string `json:"db_name"`
	// Retention is how long messages are kept (180 days in production).
	Retention time.Duration `json:"retention"`
	// Debug allows library logs below Info in tests only; production never sets it.
	Debug bool `json:"debug,omitempty"`
}

// Opener opens a person's Account inside the worker process (implemented by internal/worker). The Account lives
// until ctx ends or Logout.
type Opener func(ctx context.Context, p WorkerParams) (Account, error)
