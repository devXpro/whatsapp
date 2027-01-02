package account

import (
	"context"
	"time"
)

// WorkerParams is what the main process hands a person's worker at start, over the worker's account link (never argv
// or env). DataKey is the person's unwrapped 256-bit data key; the worker keeps it in RAM only.
type WorkerParams struct {
	Account string `json:"acc"`
	Person  string `json:"sub"`
	DataKey []byte `json:"data_key"`
	// Retention is how long messages are kept (365 days in production).
	Retention time.Duration `json:"retention"`
	// Debug allows library logs below Info in tests only; production never sets it.
	Debug bool `json:"debug,omitempty"`
}

// Records is the worker's only way to its person's stored records: requests to the main process, which alone holds
// the database and answers for that one person, whatever a request says. What crosses is sealed with the data key
// before it leaves the worker. The methods and their bodies are internal/wastore's and internal/msgstore's own. It is
// safe for concurrent use, and every call answers ErrUnavailable once the link is gone.
type Records interface {
	// Call runs method with in as its JSON body and decodes the answer into out (nil: no body).
	Call(ctx context.Context, method string, in, out any) error
}

// Opener opens a person's Account inside the worker process (implemented by internal/worker). The Account keeps
// everything it stores through rec and lives until ctx ends or Logout.
type Opener func(ctx context.Context, p WorkerParams, rec Records) (Account, error)
