// dbonly measures the Trading write path at a fixed rate without a broker.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"
	"uuid"

	"fxts_trading/internal/model"
	"fxts_trading/internal/repo"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

type sample struct {
	Planned           int           `json:"planned"`
	Submitted         int           `json:"submitted"`
	Committed         int           `json:"committed"`
	CommittedInWindow int           `json:"committed_in_window"`
	Opened            int           `json:"opened"`
	Closed            int           `json:"closed"`
	Rejected          int           `json:"rejected"`
	Failed            int           `json:"failed"`
	MaxScheduleLag    time.Duration `json:"max_schedule_lag_ns"`
}

func (s sample) sustainable() bool {
	return s.Planned > 0 && s.CommittedInWindow*100 >= s.Planned*99 &&
		s.Committed == s.Submitted && s.Rejected == 0 && s.Failed == 0
}

type batchWindow struct {
	count int
	at    time.Duration
}

func nextBatch(first, total, rate, maxBatch int, maxAge time.Duration) batchWindow {
	count := min(total-first, maxBatch, 1+int(int64(maxAge)*int64(rate)/int64(time.Second)))
	return batchWindow{count, time.Duration(int64(first+count-1) * int64(time.Second) / int64(rate))}
}

type settings struct {
	Rate        int           `json:"target_rate"`
	Accounts    int           `json:"accounts"`
	Workers     int           `json:"workers"`
	Connections int           `json:"connections"`
	Batch       int           `json:"batch_max"`
	Age         time.Duration `json:"batch_age_ns"`
	Warmup      time.Duration `json:"warmup_ns"`
	Measure     time.Duration `json:"measure_ns"`
}

func main() {
	var cfg settings
	flag.IntVar(&cfg.Rate, "rate", 0, "offered commands per second (required)")
	flag.IntVar(&cfg.Accounts, "accounts", 5000, "new experimental accounts")
	flag.IntVar(&cfg.Workers, "workers", 6, "concurrent workers with disjoint accounts")
	flag.IntVar(&cfg.Connections, "connections", 12, "total PostgreSQL pool limit")
	flag.IntVar(&cfg.Batch, "batch-max", 100, "maximum commands per worker batch")
	flag.DurationVar(&cfg.Age, "batch-age", 5*time.Millisecond, "maximum scheduled batch age")
	flag.DurationVar(&cfg.Warmup, "warmup", 30*time.Second, "unmeasured load")
	flag.DurationVar(&cfg.Measure, "measure", 120*time.Second, "measurement window")
	flag.Parse()
	dsn := os.Getenv("DBONLY_DATABASE_URL")
	if dsn == "" || flag.NArg() != 0 || cfg.Rate <= 0 || cfg.Rate > 100000 ||
		cfg.Workers <= 0 || cfg.Workers > cfg.Rate || cfg.Connections < 2 || cfg.Batch <= 0 ||
		cfg.Accounts/cfg.Workers < cfg.Batch || cfg.Age <= 0 || cfg.Age > time.Second ||
		cfg.Warmup < 0 || cfg.Warmup > time.Hour || cfg.Measure <= 0 || cfg.Measure > time.Hour ||
		cfg.Warmup%time.Second != 0 || cfg.Measure%time.Second != 0 {
		fmt.Fprintln(os.Stderr, "dbonly: provide DBONLY_DATABASE_URL for a disposable experiment DB, a positive -rate, whole-second windows and at least one batch of accounts per worker")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code, err := run(ctx, dsn, cfg)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "dbonly:", err)
	}
	os.Exit(code)
}

func run(ctx context.Context, dsn string, cfg settings) (int, error) {
	setup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	db, err := repo.Open(setup, dsn, cfg.Connections)
	if err != nil {
		return 1, errors.New("could not connect to PostgreSQL or initialize the trading schema")
	}
	defer db.Close()
	book, err := seed(setup, db, cfg.Accounts)
	if err != nil {
		return 1, err
	}
	type result struct{ warm, measured sample }
	results := make(chan result, cfg.Workers)
	start := time.Now().Add(100 * time.Millisecond)
	warmEnd := start.Add(cfg.Warmup)
	for worker := range cfg.Workers {
		rate := cfg.Rate / cfg.Workers
		if worker < cfg.Rate%cfg.Workers {
			rate++
		}
		accounts := book[worker*len(book)/cfg.Workers : (worker+1)*len(book)/cfg.Workers]
		go func() {
			warm := drive(ctx, db, accounts, rate, start, warmEnd, cfg)
			measured := drive(ctx, db, accounts, rate, warmEnd, warmEnd.Add(cfg.Measure), cfg)
			results <- result{warm, measured}
		}()
	}
	var total, warm sample
	for range cfg.Workers {
		r := <-results
		total.add(r.measured)
		warm.add(r.warm)
	}
	accept := ctx.Err() == nil && total.sustainable() && (warm.Planned == 0 || warm.sustainable())
	report := struct {
		sample
		Settings    settings `json:"settings"`
		Warmup      sample   `json:"warmup"`
		ActualRate  float64  `json:"committed_in_window_per_second"`
		Unsubmitted int      `json:"unsubmitted"`
		Sustainable bool     `json:"sustainable"`
	}{total, cfg, warm, float64(total.CommittedInWindow) / cfg.Measure.Seconds(), total.Planned - total.Submitted, accept}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return 1, err
	}
	if !accept {
		return 2, nil
	}
	return 0, nil
}

func (s *sample) add(r sample) {
	s.Planned += r.Planned
	s.Submitted += r.Submitted
	s.Committed += r.Committed
	s.CommittedInWindow += r.CommittedInWindow
	s.Opened += r.Opened
	s.Closed += r.Closed
	s.Rejected += r.Rejected
	s.Failed += r.Failed
	s.MaxScheduleLag = max(s.MaxScheduleLag, r.MaxScheduleLag)
}

type account struct{ id, order uuid.UUID }

var price = wire.FromInt(1)

func seed(ctx context.Context, db *repo.DB, n int) ([]account, error) {
	book := make([]account, n)
	for first := 0; first < n; first += 100 {
		var creates, opens []model.Item
		now := time.Now()
		for i := first; i < min(first+100, n); i++ {
			book[i].id = uuid.New()
			creates = append(creates, model.Item{
				Command: wire.Command{Timestamp: wire.Nano(now.UnixNano())},
				Kind:    model.KindCreate, Account: book[i].id, UserID: uuid.New(), Balance: wire.FromInt(1000000),
			})
			if i%2 == 0 {
				item := orderItem(book[i], now)
				book[i].order = item.OrderID
				opens = append(opens, item)
			}
		}
		out, err := db.ApplyAccount(ctx, creates)
		if !allOK(len(creates), out, err) {
			return nil, errors.New("benchmark account seed incomplete")
		}
		if len(opens) > 0 {
			out, err = db.ApplyPlace(ctx, opens)
			if !allOK(len(opens), out, err) {
				return nil, errors.New("benchmark position seed incomplete")
			}
		}
	}
	return book, nil
}

func allOK(count int, out []model.Outcome, err error) bool {
	if err != nil || len(out) != count {
		return false
	}
	for _, item := range out {
		if item.Status != wire.StatusOK {
			return false
		}
	}
	return true
}

func orderItem(a account, now time.Time) model.Item {
	item := model.Item{
		Command: wire.Command{Timestamp: wire.Nano(now.UnixNano()), Source: wire.SourceUser},
		Account: a.id, RecvAt: now, Symbol: "EURUSD", OrderID: a.order,
	}
	if a.order != uuid.Nil() {
		item.Kind, item.CloseID = model.KindClose, uuid.New()
		return item
	}
	item.Kind, item.OrderID = model.KindPlace, uuid.New()
	item.Amount, item.Side, item.Price = 10, wire.SideBuy, price
	item.Margin = (wire.PlaceOrderPayload{Amount: item.Amount}).Margin(price)
	return item
}

func drive(ctx context.Context, db *repo.DB, accounts []account, rate int, start, end time.Time, cfg settings) sample {
	s := sample{Planned: int(end.Sub(start)/time.Second) * rate}
	byID := make(map[uuid.UUID]*account, len(accounts))
	for i := range accounts {
		byID[accounts[i].id] = &accounts[i]
	}
	opens := make([]model.Item, 0, cfg.Batch)
	closes := make([]model.Item, 0, cfg.Batch)
	at := func(symbol string, now time.Time) (wire.Quote, error) {
		return wire.Quote{Symbol: symbol, Bid: wire.NewAmount(price), Ask: wire.NewAmount(price), Timestamp: now.UnixNano()}, nil
	}
	for first := 0; first < s.Planned; {
		b := nextBatch(first, s.Planned, rate, cfg.Batch, cfg.Age)
		scheduled := start.Add(b.at)
		timer := time.NewTimer(time.Until(scheduled))
		select {
		case <-ctx.Done():
			timer.Stop()
			return s
		case <-timer.C:
		}
		now := time.Now()
		s.MaxScheduleLag = max(s.MaxScheduleLag, now.Sub(scheduled))
		if !now.Before(end) {
			break
		}
		opens, closes = opens[:0], closes[:0]
		for i := first; i < first+b.count; i++ {
			item := orderItem(accounts[i%len(accounts)], now)
			if item.Kind == model.KindClose {
				closes = append(closes, item)
			} else {
				opens = append(opens, item)
			}
		}
		if len(opens) > 0 {
			out, err := db.ApplyPlace(ctx, opens)
			record(&s, byID, end, len(opens), out, err)
		}
		if len(closes) > 0 && time.Now().Before(end) && ctx.Err() == nil {
			out, err := db.ApplyClose(ctx, closes, at)
			record(&s, byID, end, len(closes), out, err)
		}
		first += b.count
	}
	return s
}

func record(s *sample, byID map[uuid.UUID]*account, end time.Time, count int, out []model.Outcome, err error) {
	inWindow := time.Now().Before(end)
	s.Submitted += count
	if err != nil || len(out) != count {
		s.Failed += count
		return
	}
	for _, result := range out {
		switch result.Status {
		case wire.StatusOK:
			s.Committed++
			if inWindow {
				s.CommittedInWindow++
			}
			a := byID[result.Item.Account]
			if result.Item.Kind == model.KindPlace {
				a.order = result.Item.OrderID
				s.Opened++
			} else {
				a.order = uuid.Nil()
				s.Closed++
			}
		case wire.StatusRejected:
			s.Rejected++
		default:
			s.Failed++
		}
	}
}
