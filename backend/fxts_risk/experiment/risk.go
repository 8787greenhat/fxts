// Package experiment exposes the Risk decision loop to the local A2 runner.
package experiment

import (
	"context"
	"errors"
	"time"

	"fxts_risk/a2trace"
	"fxts_risk/internal/repo"
	"fxts_risk/internal/risk"
	"fxts_risk/internal/state"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

type Risk struct {
	engine *risk.Engine
	db     *repo.DB
}

func Open(ctx context.Context, dsn string, out broker.Producer, observe func(a2trace.Observation)) (*Risk, error) {
	db, err := repo.Open(ctx, dsn, 8)
	if err != nil {
		return nil, err
	}
	snapshot, err := db.Snapshot(ctx)
	if err == nil && len(snapshot.Orders) == 0 {
		err = errors.New("A2 requires a seeded book with open positions")
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	view := state.New()
	if len(view.Replace(snapshot)) != 0 {
		db.Close()
		return nil, errors.New("A2 seed has inconsistent available margin")
	}
	cfg := risk.Config{
		FirstTrigger: observe, StopoutLevel: wire.FromInt(5).Shift(-1),
		QuoteMaxAge: time.Second, SyncInterval: time.Minute, CloseMaxAttempts: 3,
		ClosePendingTTL: 30 * time.Second, QuoteQueueMax: 512, TradeQueueMax: 256,
		TopicOrders: wire.TopicOrders,
	}
	return &Risk{risk.New(cfg, view, quote.NewCache(), out, db), db}, nil
}

func (r *Risk) Run(ctx context.Context) error { return r.engine.Run(ctx) }

func (r *Risk) Quote(ctx context.Context, job broker.Job) error {
	return r.engine.QuoteHandler(ctx, job)
}

func (r *Risk) Trades(ctx context.Context, job broker.Job) error {
	return r.engine.TradeHandler(ctx, job)
}

func (r *Risk) Close() { r.db.Close() }
