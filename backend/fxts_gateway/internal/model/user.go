package model

import (
	"time"
	"uuid"
)

// Role and status values. Public signup can only ever create RoleUser;
// RoleAdmin is seeded at startup (see docs/fxts_gateway/AUTH.md).
const (
	RoleUser  = "user"
	RoleAdmin = "admin"

	StatusActive    = "active"
	StatusSuspended = "suspended"
)

// User is a persisted account row. PasswordHash stays inside the service and
// repo layers and is never serialized.
type User struct {
	ID           uuid.UUID
	Username     string // stored lowercase; matched case-insensitively
	Email        string // stored as given; uniqueness compares lower(email)
	PasswordHash string
	Role         string
	Status       string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// UserResponse is the JSON view of a user, the same shape on every endpoint
// that returns one.
type UserResponse struct {
	ID        uuid.UUID `json:"id"`
	Username  string    `json:"username"`
	Email     string    `json:"email"`
	Role      string    `json:"role"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (u User) Response() UserResponse {
	return UserResponse{
		ID:        u.ID,
		Username:  u.Username,
		Email:     u.Email,
		Role:      u.Role,
		Status:    u.Status,
		CreatedAt: u.CreatedAt,
		UpdatedAt: u.UpdatedAt,
	}
}

// CreateUserRequest is the POST /users body: exactly these three fields.
type CreateUserRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Email    string `json:"email"`
}

// PatchUserRequest is the PATCH /users/me body. A nil field means "leave it
// alone"; the allow-list is exactly these two fields.
type PatchUserRequest struct {
	Username *string `json:"username"`
	Email    *string `json:"email"`
}

// PasswordRequest is the PUT /users/me/password body. The current password is
// required so a stolen access token cannot take over an account.
type PasswordRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}
