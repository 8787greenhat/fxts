package service

import (
	"context"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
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
