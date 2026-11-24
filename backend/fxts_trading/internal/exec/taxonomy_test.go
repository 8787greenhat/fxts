package exec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"fxts_trading/internal/model"
)

// netError is a stand-in for the connection errors a driver surfaces: it is a
// net.Error whose Timeout reports whether the peer stopped answering in time.
type netError struct{ timeout bool }

func (e netError) Error() string   { return "i/o timeout" }
func (e netError) Timeout() bool   { return e.timeout }
func (e netError) Temporary() bool { return e.timeout }

func pgErr(code string) error {
	return &pgconn.PgError{Code: code, Message: "boom"}
}

// The whole retry policy hangs on this one function: retrying a caller's mistake
// wastes a transaction and answers the command late, while not retrying a broken
// connection answers a command that could have succeeded.
func TestIsInfraSeparatesOurFaultFromTheirs(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nothing", nil, false},
		{"a plain error", errors.New("boom"), false},

		{"serialization conflict", pgErr("40001"), true},
		{"deadlock", pgErr("40P01"), true},
		{"connection closed mid-flight", pgErr("08006"), true},
		{"pool exhausted", pgErr("53101"), true},
		{"statement cancelled by timeout", pgErr("57014"), true},
		{"database shutting down", pgErr("57P01"), true},
		{"lock wait exceeded", pgErr("55P03"), true},

		{"unique violation", pgErr("23505"), false},
		{"foreign key", pgErr("23503"), false},
		{"value out of range", pgErr("22003"), false},
		{"syntax", pgErr("42601"), false},

		{"no rows is an answer, not an outage", pgx.ErrNoRows, false},
		{"the peer went away", io.EOF, true},
		{"a wrapped EOF", fmt.Errorf("read message: %w", io.EOF), true},
		{"our transaction ran out of time", context.DeadlineExceeded, true},
		{"a wrapped deadline", fmt.Errorf("commit: %w", context.DeadlineExceeded), true},
		{"a timed out connection", netError{timeout: true}, true},
		{"a connection that failed without timing out", netError{timeout: false}, false},

		// Shutting down is not a failure of the command: reporting it as
		// infrastructure keeps the offset uncommitted, so the next partition owner
		// answers it instead of us answering it with a bogus INTERNAL.
		{"we are shutting down", context.Canceled, true},

		{"a batch a guard refused", fmt.Errorf("%w: quota", model.ErrRollback), false},
	} {
		got := IsInfra(tc.err)
		require.Equal(t, tc.want, got, tc.name)
	}
}

func TestErrRollbackIsNotAnErrorToRetry(t *testing.T) {
	// A guard refuses the same way every time, so replaying the batch would only
	// repeat the refusal. The drain is what turns it into a per-item reason.
	err := fmt.Errorf("%w: account 7 has quota 1, margin 2", model.ErrRollback)
	require.False(t, IsInfra(err))
	require.ErrorIs(t, err, model.ErrRollback)
}
