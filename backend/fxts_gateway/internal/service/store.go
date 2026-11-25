package service

import (
	"context"
	"time"
	"uuid"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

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
