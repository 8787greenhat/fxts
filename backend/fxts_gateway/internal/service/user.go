package service

import (
	"context"
	"uuid"

	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/model"

	"golang.org/x/crypto/bcrypt"
)

// Users is the account lifecycle: signup, profile reads and updates, password
// changes, and deletion.
type Users struct {
	users  userStore
	tokens tokenStore
}

func NewUsers(users userStore, tokens tokenStore) *Users {
	return &Users{users: users, tokens: tokens}
}

// Create signs up a public account. It can only ever produce model.RoleUser;
// admins come from SeedAdmin.
func (s *Users) Create(ctx context.Context, req model.CreateUserRequest) (model.UserResponse, error) {
	username, err := validateUsername(req.Username)
	if err != nil {
		return model.UserResponse{}, err
	}
	email, err := validateEmail(req.Email)
	if err != nil {
		return model.UserResponse{}, err
	}
	if err := validatePassword(req.Password); err != nil {
		return model.UserResponse{}, err
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return model.UserResponse{}, err
	}
	id := uuid.NewV7()

	user, err := s.users.Create(ctx, id, username, email, string(hash), model.RoleUser)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return user.Response(), nil
}

// Me returns the account behind an access token. A suspended account is still
// reported, so a client can discover the suspension instead of guessing.
func (s *Users) Me(ctx context.Context, id uuid.UUID) (model.UserResponse, error) {
	user, err := s.users.GetByID(ctx, id)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return user.Response(), nil
}

// Patch applies the allow-listed fields (username, email) and keeps the
// immutable id, so existing tokens stay valid across a rename.
func (s *Users) Patch(ctx context.Context, id uuid.UUID, req model.PatchUserRequest) (model.UserResponse, error) {
	user, err := s.activeUser(ctx, id)
	if err != nil {
		return model.UserResponse{}, err
	}

	username, email := user.Username, user.Email
	if req.Username != nil {
		if username, err = validateUsername(*req.Username); err != nil {
			return model.UserResponse{}, err
		}
	}
	if req.Email != nil {
		if email, err = validateEmail(*req.Email); err != nil {
			return model.UserResponse{}, err
		}
	}

	updated, err := s.users.UpdateProfile(ctx, id, username, email)
	if err != nil {
		return model.UserResponse{}, storeErr(err)
	}
	return updated.Response(), nil
}

// ChangePassword verifies the current password, stores the new hash, and
// revokes the user's refresh token. The issued access token stays valid until
// it expires — see docs/AUTH.md.
func (s *Users) ChangePassword(ctx context.Context, id uuid.UUID, current, next string) error {
	user, err := s.activeUser(ctx, id)
	if err != nil {
		return err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(current)); err != nil {
		return ErrInvalidCredentials
	}
	if err := validatePassword(next); err != nil {
		return err
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(next), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	if err := s.users.UpdatePassword(ctx, id, string(hash)); err != nil {
		return storeErr(err)
	}
	return s.tokens.DeleteByUser(ctx, id)
}

// Delete removes the account for good. The refresh token goes with it via
// ON DELETE CASCADE. Suspension does not block this: deletion is the way out of
// a suspended account.
func (s *Users) Delete(ctx context.Context, id uuid.UUID) error {
	if err := s.users.Delete(ctx, id); err != nil {
		return storeErr(err)
	}
	return nil
}

// activeUser loads a row and refuses writes for a suspended account.
func (s *Users) activeUser(ctx context.Context, id uuid.UUID) (model.User, error) {
	user, err := s.users.GetByID(ctx, id)
	if err != nil {
		return model.User{}, storeErr(err)
	}
	if user.Status != model.StatusActive {
		return model.User{}, ErrAccountSuspended
	}
	return user, nil
}

// SeedAdmin creates the first admin when none exists. Public signup never
// reaches here. Missing ADMIN_* is a warning, not a startup failure: the
// gateway still serves user accounts without an admin.
func SeedAdmin(ctx context.Context, users userStore, username, password string) error {
	if username == "" || password == "" {
		logger.L.Warn("service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded")
		return nil
	}

	count, err := users.CountAdmins(ctx)
	if err != nil {
		return err
	}
	if count > 0 {
		return nil
	}

	normalized, err := validateUsername(username)
	if err != nil {
		return err
	}
	if err := validatePassword(password); err != nil {
		return err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	id := uuid.NewV7()

	// An admin has no real mailbox, so the address is derived; the uniqueness
	// index still applies to it.
	if _, err := users.Create(ctx, id, normalized, normalized+"@gateway.local", string(hash), model.RoleAdmin); err != nil {
		return storeErr(err)
	}
	logger.L.Info("service: seeded admin account", "username", normalized)
	return nil
}
