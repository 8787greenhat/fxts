// Package experiment exposes Trading's batch engine to the local A2 runner.
package experiment

import (
	"context"
	"sync"
	"time"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/repo"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

type Trading struct {
	db      *repo.DB
	quotes  *quote.Cache
	engines []*exec.Engine
}

func Open(ctx context.Context, dsn string, partitions int, out broker.Producer) (*Trading, error) {
	db, err := repo.Open(ctx, dsn, 16)
	if err != nil {
		return nil, err
	}
	t := &Trading{db: db, quotes: quote.NewCache()}
	for range partitions {
		t.engines = append(t.engines, exec.NewEngine(exec.Engine{
			Applier: db, Producer: out, Quotes: t.quotes,
			Topic: wire.TopicOrders, Trades: wire.TopicTrades,
			MaxMsgs: 100, MaxAge: 5 * time.Millisecond, Retries: 3, TxTimeout: 5 * time.Second,
			QuoteMaxAge: time.Second, CmdMaxAge: 30 * time.Second, CmdMaxSkew: 5 * time.Second,
		}))
	}
	return t, nil
}

func (t *Trading) Run(ctx context.Context) {
	var workers sync.WaitGroup
	for _, e := range t.engines {
		workers.Go(func() { _ = e.Run(ctx) })
	}
	workers.Wait()
}

func (t *Trading) Quote(batch wire.QuoteBatch) { t.quotes.Apply(batch, 5*time.Second, time.Now()) }

func (t *Trading) Orders(ctx context.Context, job broker.Job) error {
	return t.engines[job.Partition].Handle(ctx, job)
}

func (t *Trading) Close() { t.db.Close() }
