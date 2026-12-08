// Command fxts_a2 runs the A2 liquidation path against a disposable seeded DB.
package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"fxts_risk/a2trace"
	risk "fxts_risk/experiment"
	trading "fxts_trading/experiment"
	"github.com/jackc/pgx/v5"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"golang.org/x/sync/errgroup"
)

const partitions = 6

type relay struct {
	ctx     context.Context
	topic   string
	next    chan []broker.Message
	pending *atomic.Int64
}

// Produce acknowledges only this process's queue. Both consumers still use
// their ordinary Job handlers and complete work through the Commit callback.
func (r relay) Produce(ctx context.Context, messages []broker.Message) error {
	for _, m := range messages {
		if m.Topic != r.topic {
			return fmt.Errorf("unexpected local topic %q, expected %q", m.Topic, r.topic)
		}
	}
	if len(messages) == 0 {
		return nil
	}
	messages = append([]broker.Message(nil), messages...)
	for i := range messages {
		messages[i].PublishTime = time.Now()
	}
	n := int64(len(messages))
	r.pending.Add(n)
	select {
	case r.next <- messages:
		return nil
	case <-r.ctx.Done():
		r.pending.Add(-n)
		return r.ctx.Err()
	case <-ctx.Done():
		r.pending.Add(-n)
		return ctx.Err()
	}
}

func (r relay) Close() error { return nil }

func route(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % partitions)
}

func serveOrders(ctx context.Context, r relay, handle broker.Handler) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case messages := <-r.next:
			var groups [partitions][]broker.Message
			for _, m := range messages {
				p := route(m.Key)
				groups[p] = append(groups[p], m)
			}
			for p, list := range groups {
				if len(list) == 0 {
					continue
				}
				if err := handle(ctx, broker.Job{Topic: r.topic, Partition: int32(p), Msgs: list, Commit: complete(r.pending, len(list))}); err != nil {
					return err
				}
			}
		}
	}
}

func complete(pending *atomic.Int64, count int) func() error {
	return func() error {
		pending.Add(-int64(count))
		return nil
	}
}

func serveTrades(ctx context.Context, r relay, handle broker.Handler) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case messages := <-r.next:
			for _, message := range messages {
				event, err := wire.ParseEvent(message.Value)
				if err != nil {
					return err
				}
				if event.Status != wire.StatusOK {
					return fmt.Errorf("Trading refused or failed a command: %s", event.Code())
				}
			}
			if err := handle(ctx, broker.Job{Topic: r.topic, Msgs: messages, Commit: complete(r.pending, len(messages))}); err != nil {
				return err
			}
		}
	}
}

func main() {
	replayPath := flag.String("replay-csv", "", "A2 market replay CSV")
	from := flag.Duration("from", 10*time.Minute, "inclusive replay offset")
	to := flag.Duration("to", 20*time.Minute, "exclusive replay offset")
	out := flag.String("out", "", "new output directory")
	flag.Parse()
	dbURL, riskURL := os.Getenv("A2_DATABASE_URL"), os.Getenv("A2_RISK_DATABASE_URL")
	if *replayPath == "" || *out == "" || dbURL == "" || riskURL == "" || *from < 0 || *to <= *from {
		fmt.Fprintln(os.Stderr, "require -replay-csv, -out, A2_DATABASE_URL for a disposable seeded DB, and A2_RISK_DATABASE_URL for its read-only role")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *replayPath, *from, *to, *out, dbURL, riskURL)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "a2:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, path string, from, to time.Duration, out, dbURL, riskURL string) (runErr error) {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	ticks, err := readReplay(in, from, to)
	_ = in.Close()
	if err != nil {
		return err
	}
	db, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return errors.New("cannot connect to the A2 PostgreSQL database")
	}
	defer db.Close(context.Background())
	var positions, existingCloses int
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM orders WHERE symbol='KRMUSD' AND side='BUY' AND status='OPEN'),
		(SELECT count(*) FROM closes)`).Scan(&positions, &existingCloses); err != nil {
		return fmt.Errorf("check A2 seed: %w", err)
	}
	if positions == 0 || existingCloses != 0 {
		return errors.New("restore a fresh seeded experiment DB with open KRMUSD longs and no closes")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		return err
	}
	quoteFile, err := os.Create(filepath.Join(out, "quotes.csv"))
	if err != nil {
		return err
	}
	quotes := csv.NewWriter(quoteFile)
	defer func() {
		quotes.Flush()
		runErr = errors.Join(runErr, quotes.Error(), quoteFile.Close())
	}()
	if err := quotes.Write([]string{"offset_ms", "quote_ns", "bid", "ask"}); err != nil {
		return err
	}
	tf, err := os.Create(filepath.Join(out, "triggers.csv"))
	if err != nil {
		return err
	}
	trace, err := a2trace.New(tf)
	if err != nil {
		return errors.Join(err, tf.Close())
	}
	defer func() { runErr = errors.Join(runErr, trace.Flush(), tf.Close()) }()
	if err := runReplay(ctx, ticks, from, quotes, trace, dbURL, riskURL); err != nil {
		return err
	}
	closeFile, err := os.Create(filepath.Join(out, "closes.csv"))
	if err != nil {
		return err
	}
	_, err = db.PgConn().CopyTo(ctx, closeFile, `COPY (
		SELECT o.order_id,o.account_id,o.status,c.close_id,c.source,c.amount,
		       c.close_quote,c.recv_at,c.commit_at,a.balance
		FROM orders o JOIN accounts a USING (account_id)
		LEFT JOIN closes c USING (order_id)
		WHERE o.symbol='KRMUSD' AND o.side='BUY' ORDER BY o.order_id
	) TO STDOUT WITH CSV HEADER`)
	return errors.Join(err, closeFile.Close())
}

func runReplay(ctx context.Context, ticks []tick, from time.Duration, quotes *csv.Writer, trace *a2trace.Recorder, dbURL, riskURL string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, working := errgroup.WithContext(ctx)
	var pending atomic.Int64
	orders := relay{working, wire.TopicOrders, make(chan []broker.Message, 64), &pending}
	trades := relay{working, wire.TopicTrades, make(chan []broker.Message, 256), &pending}
	t, err := trading.Open(working, dbURL, partitions, trades)
	if err != nil {
		return err
	}
	defer t.Close()
	r, err := risk.Open(working, riskURL, orders, trace.Record)
	if err != nil {
		return err
	}
	defer r.Close()
	g.Go(func() error { t.Run(working); return nil })
	g.Go(func() error { return r.Run(working) })
	g.Go(func() error { return serveOrders(working, orders, t.Orders) })
	g.Go(func() error { return serveTrades(working, trades, r.Trades) })

	err = play(working, ticks, from, quotes, t, r)
	if err == nil {
		err = drain(working, &pending)
	}
	cancel()
	if workersErr := g.Wait(); workersErr != nil && !errors.Is(workersErr, context.Canceled) {
		return workersErr
	}
	return err
}

func play(ctx context.Context, ticks []tick, from time.Duration, quotes *csv.Writer, t *trading.Trading, r *risk.Risk) error {
	start := time.Now()
	for _, tick := range ticks {
		timer := time.NewTimer(time.Until(start.Add(tick.offset - from)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		now := time.Now()
		for i := range tick.quotes {
			tick.quotes[i].Timestamp = now.UnixNano()
		}
		batch := wire.QuoteBatch{Timestamp: now.UnixNano(), Quotes: tick.quotes}
		payload, err := batch.Marshal()
		if err != nil {
			return err
		}
		for _, q := range tick.quotes {
			if q.Symbol == "KRMUSD" {
				if err := quotes.Write([]string{strconv.FormatInt(tick.offset.Milliseconds(), 10),
					strconv.FormatInt(q.Timestamp, 10), q.Bid.String(), q.Ask.String()}); err != nil {
					return err
				}
			}
		}
		t.Quote(batch)
		job := broker.Job{Topic: wire.TopicQuotes, Msgs: []broker.Message{{Topic: wire.TopicQuotes, Value: payload, PublishTime: now}}, Commit: func() error { return nil }}
		if err := r.Quote(ctx, job); err != nil {
			return err
		}
	}
	return nil
}

func drain(ctx context.Context, pending *atomic.Int64) error {
	bound, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for pending.Load() != 0 {
		select {
		case <-bound.Done():
			return fmt.Errorf("A2 drain left %d messages: %w", pending.Load(), bound.Err())
		case <-tick.C:
		}
	}
	return ctx.Err()
}
