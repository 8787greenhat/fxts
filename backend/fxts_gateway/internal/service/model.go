package service

import (
	"context"
	"sync"
	"time"
	"uuid"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

// What this package holds itself. Everything here is private: the handlers and
// cmd/ see only the exported types in the files that serve them, and these are
// the shapes those files pass between themselves.

// userStore and tokenStore are the persistence the services need. *repo.Users
// and *repo.Tokens implement them; tests substitute fakes.
type userStore interface {
	Create(ctx context.Context, id uuid.UUID, username, email, passwordHash, role string) (model.User, error)
	GetByID(ctx context.Context, id uuid.UUID) (model.User, error)
	GetByUsername(ctx context.Context, username string) (model.User, error)
	UpdateProfile(ctx context.Context, id uuid.UUID, username, email string) (model.User, error)
	UpdatePassword(ctx context.Context, id uuid.UUID, passwordHash string) error
	Delete(ctx context.Context, id uuid.UUID) error
	CountAdmins(ctx context.Context) (int, error)
}

type tokenStore interface {
	Store(ctx context.Context, jti string, userID uuid.UUID, expiresAt time.Time) error
	Rotate(ctx context.Context, presentedJTI, nextJTI string, userID uuid.UUID, expiresAt time.Time) (bool, error)
	DeleteByJTI(ctx context.Context, jti string) error
	DeleteByUser(ctx context.Context, userID uuid.UUID) error
}

// bindingStore is the user↔account binding table. *repo.Bindings implements it.
type bindingStore interface {
	Bind(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error)
	Rename(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error)
	Get(ctx context.Context, accountID, userID uuid.UUID) (model.AccountBinding, error)
	ListByUser(ctx context.Context, userID uuid.UUID) ([]model.AccountBinding, error)
	Owner(ctx context.Context, accountID uuid.UUID) (repo.AccountOwner, error)
}

// tradingReader is what this service may read in fxts_trading's database: the three
// published views and nothing else. *repo.GatewayReader implements it.
type tradingReader interface {
	AccountStates(ctx context.Context, accountIDs []uuid.UUID) (map[uuid.UUID]repo.TradingAccount, error)
	OpenTotalsByAccount(ctx context.Context, accountIDs []uuid.UUID) (map[uuid.UUID]repo.OpenTotals, error)
	Orders(ctx context.Context, q repo.OrdersQuery) ([]repo.TradingOrder, error)
	OrderAccount(ctx context.Context, orderID uuid.UUID) (uuid.UUID, error)
}

// publisher is the message seam. broker.Producer implements it: one topic, one
// message, and no batching — a command is worth a round trip of its own.
type publisher interface {
	Publish(ctx context.Context, topic string, msg broker.Message) error
}

// command is one thing to publish. Source is not a caller's input: it is the
// publisher's answer to "who is sending this", derived from a role read from this
// service's own database, which is what keeps it true after a demotion.
type command struct {
	Type      string
	Source    string
	UserID    uuid.UUID
	AccountID uuid.UUID
	Payload   any
	// LogFields are extra pairs written with the publish, such as order_id. They
	// are what lets a human follow one command from the request log to the topic.
	LogFields []string
}

// commandPublisher renders an envelope and sends it to one topic. Every write this
// service makes goes through here, so there is one place that decides what a
// command looks like on the wire and what gets logged about it.
type commandPublisher struct {
	pub   publisher
	clock func() time.Time
}

// rateLimiter is a token bucket per user on order commands. It lives in memory on
// purpose: this is a guard against one runaway client, not a quota the service has
// to enforce across instances. A second gateway instance doubles what one user can
// publish, and that is the honest trade — the alternative is a database write on
// every request, which turns a rate limiter into the thing that limits throughput.
// See docs/TODO.md for the shared-limiter option.
type rateLimiter struct {
	perSecond float64
	burst     int

	mu      sync.Mutex
	buckets map[uuid.UUID]*bucket
	now     func() time.Time
}

// bucket is one user's tokens and when they were last counted. Refills happen on
// touch rather than on a timer: there is no worker, and nothing to sweep when a
// user stops sending.
type bucket struct {
	tokens float64
	seen   time.Time
}
