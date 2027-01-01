package worker

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestNoDatabaseClient: a worker has no way to the database, not even the code of a client; the records come over its
// link. Only the encoding (bson) stays, which the sealed values are made of.
func TestNoDatabaseClient(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	require.Contains(t, string(out), "go.mongodb.org/mongo-driver/v2/bson\n")
	for pkg := range strings.Lines(string(out)) {
		require.NotContains(t, pkg, "mongo-driver/v2/mongo")
		require.NotContains(t, pkg, "mongo-driver/v2/x/mongo")
		require.NotContains(t, pkg, "internal/docdb/mongodb")
		require.NotContains(t, pkg, "internal/records")
	}
}
