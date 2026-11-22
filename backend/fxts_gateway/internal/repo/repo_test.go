package repo

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
)

// TestDatabase drives the real queries. It is skipped unless DATABASE_URL points
// at a reachable Postgres, so `go test ./...` stays runnable without one.
func TestDatabase(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping database tests")
	}

	ctx := context.Background()
	db, err := Open(ctx, dsn, 2)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		t.Fatalf("ApplySchema: %v", err)
	}
	// Applying twice must be a no-op.
	if err := db.ApplySchema(ctx); err != nil {
		t.Fatalf("ApplySchema (second run): %v", err)
	}

	users := NewUsers(db)
	tokens := NewTokens(db)

	suffix := uuid.New().String()[:8]
	username := "itest-" + suffix
	email := username + "@example.com"
	otherCaseEmail := strings.ToUpper(username) + "@EXAMPLE.COM"

	id := uuid.New()
	created, err := users.Create(ctx, id, username, email, "hash-1", model.RoleUser)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { _ = users.Delete(context.Background(), id) })

	if created.ID != id || created.Username != username || created.Role != model.RoleUser || created.Status != model.StatusActive {
		t.Errorf("Create returned %+v", created)
	}
	if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Errorf("timestamps not returned: %+v", created)
	}

	if _, err := users.Create(ctx, uuid.New(), username, "someone@example.com", "hash", model.RoleUser); err != ErrDuplicateUsername {
		t.Errorf("duplicate username = %v, want ErrDuplicateUsername", err)
	}
	if _, err := users.Create(ctx, uuid.New(), "itest-"+suffix+"-2", email, "hash", model.RoleUser); err != ErrDuplicateEmail {
		t.Errorf("duplicate email (same case) = %v, want ErrDuplicateEmail", err)
	}
	if _, err := users.Create(ctx, uuid.New(), "itest-"+suffix+"-3", otherCaseEmail, "hash", model.RoleUser); err != ErrDuplicateEmail {
		t.Errorf("duplicate email (other case) = %v, want ErrDuplicateEmail", err)
	}

	found, err := users.GetByUsername(ctx, username)
	if err != nil {
		t.Fatalf("GetByUsername: %v", err)
	}
	if found.ID != id || found.PasswordHash != "hash-1" {
		t.Errorf("GetByUsername returned %+v", found)
	}
	if _, err := users.GetByID(ctx, uuid.New()); err != ErrNoUser {
		t.Errorf("GetByID(unknown) = %v, want ErrNoUser", err)
	}

	renamed := "itest-renamed-" + suffix
	updated, err := users.UpdateProfile(ctx, id, renamed, "renamed."+username+"@example.com")
	if err != nil {
		t.Fatalf("UpdateProfile: %v", err)
	}
	if updated.ID != id || updated.Username != renamed {
		t.Errorf("UpdateProfile returned %+v, want the same id and the new username", updated)
	}
	// A rename must advance updated_at, since the row really changed.
	if !updated.UpdatedAt.After(created.UpdatedAt) {
		t.Errorf("updated_at = %v, want later than the original %v", updated.UpdatedAt, created.UpdatedAt)
	}
	if _, err := users.GetByUsername(ctx, username); err != ErrNoUser {
		t.Errorf("GetByUsername(old name) = %v, want ErrNoUser", err)
	}

	if err := users.UpdatePassword(ctx, id, "hash-2"); err != nil {
		t.Fatalf("UpdatePassword: %v", err)
	}
	after, err := users.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("GetByID after UpdatePassword: %v", err)
	}
	if after.PasswordHash != "hash-2" {
		t.Errorf("password_hash = %q, want hash-2", after.PasswordHash)
	}
	if err := users.UpdatePassword(ctx, uuid.New(), "hash-3"); err != ErrNoUser {
		t.Errorf("UpdatePassword(unknown) = %v, want ErrNoUser", err)
	}

	// The refresh token table keeps exactly one row per user.
	first, second := "jti-"+suffix, "jti-2-"+suffix
	if err := tokens.Store(ctx, first, id, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if err := tokens.Store(ctx, second, id, time.Now().Add(2*time.Hour)); err != nil {
		t.Fatalf("Store (replacement): %v", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", id.String()); n != 1 {
		t.Errorf("rows for one user = %d, want 1 (a new login replaces the old token)", n)
	}

	ok, err := tokens.Rotate(ctx, second, "jti-3-"+suffix, id, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if !ok {
		t.Error("Rotate of the current token reported false")
	}
	ok, err = tokens.Rotate(ctx, second, "jti-4-"+suffix, id, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("Rotate (replay): %v", err)
	}
	if ok {
		t.Error("Rotate of a replayed token reported true")
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", id.String()); n != 1 {
		t.Errorf("rows after a replayed rotate = %d, want 1 (a replay revokes nothing)", n)
	}

	if err := tokens.DeleteByUser(ctx, id); err != nil {
		t.Fatalf("DeleteByUser: %v", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", id.String()); n != 0 {
		t.Errorf("rows after DeleteByUser = %d, want 0", n)
	}
	if err := tokens.DeleteByUser(ctx, uuid.New()); err != nil {
		t.Errorf("DeleteByUser(unknown) = %v, want nil", err)
	}

	// A password-change revoke followed by account deletion must leave nothing.
	if err := tokens.Store(ctx, "jti-5-"+suffix, id, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if err := users.Delete(ctx, id); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := users.Delete(ctx, id); err != ErrNoUser {
		t.Errorf("second Delete = %v, want ErrNoUser", err)
	}
	if n := countRows(ctx, t, db, "refresh_tokens WHERE user_id = $1", id.String()); n != 0 {
		t.Errorf("orphaned refresh rows = %d, want 0 (ON DELETE CASCADE)", n)
	}
}

func countRows(ctx context.Context, t *testing.T, db *DB, where string, arg string) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM "+where, arg).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}
