package repo

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"

	"fxts_trading/internal/metrics"
)

// The two timestamps a command's row carries about how it reached the database:
// `recv_at`, when this process read the message off the broker, and `commit_at`,
// when the transaction that wrote the row committed.
//
// `recv_at` is known before the transaction runs, so it is written inside it, next
// to the money. `commit_at` is not: no transaction can stamp the commit it is
// about to make, so it is written by a second statement once that commit has
// returned. A row with no `commit_at` therefore means the stamp never arrived — a
// crash between the two, or a stamp the database refused — and not that the row is
// not durable. See docs/adr/fxts_trading/0018.

// stampGrace bounds the post-commit stamp. The row it stamps is already durable and
// already answered, so this is a measurement write: it gets a window of its own when
// the flush has spent its budget, enough to record a commit that happened, not
// enough to hold the process open.
const stampGrace = 2 * time.Second

const (
	commitAtOrders = `UPDATE orders SET commit_at = $2 WHERE order_id = ANY($1)`
	commitAtCloses = `UPDATE closes SET commit_at = $2 WHERE close_id = ANY($1)`
)

// stamp is the post-commit write one transaction earned: which rows, stamped by
// which statement. A replay writes no row, so it earns nothing, and an account
// command has no row of its own to stamp.
type stamp struct {
	stmt string
	ids  []uuid.UUID
}

// noStamp is what a path that wrote nothing returns.
var noStamp = stamp{}

// stampRows is the stamp for the rows a successful transaction created.
func stampRows(stmt string, ids []uuid.UUID) stamp { return stamp{stmt: stmt, ids: ids} }

// stampCommitted records the instant this transaction's commit returned, for the
// rows it wrote. It runs after the commit, so it cannot be part of the transaction
// it measures, and its failure is never a command's failure: the answer has already
// been decided and the row is already durable. Losing a stamp costs a measurement
// and shows up as commit_at IS NULL, which is the same shape a crash leaves.
func (d *DB) stampCommitted(ctx context.Context, st stamp) {
	if st.stmt == "" || len(st.ids) == 0 {
		return
	}

	at := time.Now().UnixNano()

	// Its own window, and never an already-expired one: the flush may have spent
	// TX_TIMEOUT getting here, and a commit that happened is still worth recording.
	// The cap is what keeps a measurement write from holding a batch open — the
	// events and the acknowledgment come after this, as they do after a publish
	// (docs/adr/fxts_trading/0008).
	sctx := ctx
	if sctx.Err() != nil {
		sctx = context.Background()
	}
	sctx, cancel := context.WithTimeout(sctx, stampGrace)
	defer cancel()

	if _, err := d.pool.Exec(sctx, st.stmt, pguuid.ToSlice(st.ids), at); err != nil {
		metrics.CommitStampFailures.Inc()
		logger.L.Warn("commit_at stamp failed, rows left unstamped",
			"rows", len(st.ids), "commit_at", at, "err", err)
	}
}

// recvNano is a row's recv_at: the instant this process read the command, or NULL
// when nobody observed one. An item with no receive time — one a test built by hand,
// or one a future caller assembles somewhere else — writes NULL rather than an
// instant that was never measured, which is the difference between a missing
// measurement and a wrong one.
func recvNano(at time.Time) pgtype.Int8 {
	if at.IsZero() {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: at.UnixNano(), Valid: true}
}
