package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

func newProvisioner() (*Provisioner, *fakeBindings, *fakeTrading, *fakePublisher) {
	bindings, trading, pub := newFakeBindings(), newFakeTrading(), &fakePublisher{}
	provisioner, err := NewProvisioner(bindings, trading, pub, "fx.accounts")
	if err != nil {
		panic("NewProvisioner: " + err.Error())
	}
	return provisioner, bindings, trading, pub
}

// TestProvisionRecordsThenPublishes: the binding is written first and the command
// carries the same freshly minted account id, so the two databases agree on an id
// nobody else is allowed to choose. See docs/adr/0001.
func TestProvisionRecordsThenPublishes(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, _, pub := newProvisioner()

	binding, err := provisioner.Provision(context.Background(), userID, "Main", "1000.0000000000")
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if binding.AccountID == uuid.Nil() || !isUUIDv7(binding.AccountID) {
		t.Errorf("account_id = %v, want a fresh UUIDv7 so ids sort with time", binding.AccountID)
	}
	if binding.UserID != userID || binding.Alias != "Main" {
		t.Errorf("binding = %+v, want the operator's user and alias", binding)
	}
	if bindings.rows[binding.AccountID].AccountID != binding.AccountID {
		t.Error("the binding was not recorded")
	}

	msg := pub.one(t)
	if msg.topic != "fx.accounts" {
		t.Errorf("topic = %q, want fx.accounts", msg.topic)
	}
	if msg.env.CommandType != model.CmdCreateAccount {
		t.Errorf("command_type = %q, want %s", msg.env.CommandType, model.CmdCreateAccount)
	}
	// cmd/accountctl is not a user, and its commands must not look like one's:
	// fxts_trading records who made the account, and "an operator" is the truth.
	if msg.env.Source != model.SourceAccountCtl {
		t.Errorf("source = %q, want %s", msg.env.Source, model.SourceAccountCtl)
	}
	if string(msg.msg.Key) != binding.AccountID.String() {
		t.Errorf("key = %q, want the account id so one account's commands stay ordered", string(msg.msg.Key))
	}

	var payload model.CreateAccountPayload
	msg.payload(t, &payload)
	if payload.UserID != userID || payload.AccountID != binding.AccountID {
		t.Errorf("payload ids = %+v, want user %v account %v", payload, userID, binding.AccountID)
	}
	if payload.Balance != "1000.0000000000" {
		t.Errorf("balance = %q, want the seed untouched as a decimal string", payload.Balance)
	}
}

// TestProvisionKeepsTheBindingWhenThePublishFails: the account the gateway knows
// about and trading does not is the record of what needs republishing. Rolling the
// binding back would destroy the only evidence, and the id is not something a user
// can see anyway.
func TestProvisionKeepsTheBindingWhenThePublishFails(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, trading, pub := newProvisioner()
	pub.fail = errors.New("broker: topic fx.accounts is unavailable")

	binding, err := provisioner.Provision(context.Background(), userID, "Half made", "1000")
	if !is(err, ErrPublishFailed) {
		t.Fatalf("Provision with a dead broker = %v, want ErrPublishFailed", err)
	}
	if binding.AccountID == uuid.Nil() {
		t.Fatal("no binding was returned, so the operator cannot be told which account to republish")
	}
	if !strings.Contains(err.Error(), binding.AccountID.String()) {
		t.Errorf("error %q does not name the account_id that has to be republished", err)
	}
	if _, ok := bindings.rows[binding.AccountID]; !ok {
		t.Error("the binding was rolled back, which loses the only record of the half-made account")
	}

	// It reads as unprovisioned rather than as missing: that is the truth a
	// maintainer can act on.
	list, err := NewAccounts(bindings, trading).List(context.Background(), userID, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].Provisioned || list.Items[0].Balance != nil {
		t.Errorf("the half-made account reads as %+v, want one unprovisioned account", list.Items)
	}
	if provisioned, err := provisioner.IsProvisioned(context.Background(), binding.AccountID); err != nil || provisioned {
		t.Errorf("IsProvisioned = %v %v, want false: trading has no row yet", provisioned, err)
	}
}

// TestProvisionRefusesBeforeWritingAnything: an alias or a seed the operator typed
// wrongly must not leave a binding, or a command, behind.
func TestProvisionRefusesBeforeWritingAnything(t *testing.T) {
	userID := uuid.New()

	for _, tc := range []struct {
		name    string
		alias   string
		balance string
		field   string
	}{
		{"no alias", "", "1000", "alias"},
		{"an alias over the ceiling", strings.Repeat("x", maxAliasLen+1), "1000", "alias"},
		{"no balance", "Main", "", "balance"},
		{"a negative seed", "Main", "-1", "balance"},
		{"too many decimal places", "Main", "1.00000000000", "balance"},
		{"not a number", "Main", "1000abc", "balance"},
	} {
		provisioner, bindings, _, pub := newProvisioner()
		_, err := provisioner.Provision(context.Background(), userID, tc.alias, tc.balance)
		if !isValidation(err) || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s = %v, want a validation failure naming %q", tc.name, err, tc.field)
		}
		if len(bindings.rows) != 0 {
			t.Errorf("%s recorded a binding anyway", tc.name)
		}
		if len(pub.sent) != 0 {
			t.Errorf("%s published a command anyway", tc.name)
		}
	}
}

// TestProvisionTrimsButKeepsTheAliasAsTyped: uniqueness is compared case-folded
// while the stored name is what the user wrote, the same rule PUT /accounts uses.
func TestProvisionTrimsButKeepsTheAliasAsTyped(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, _, pub := newProvisioner()

	binding, err := provisioner.Provision(context.Background(), userID, "  My Desk  ", "1000")
	mustNotErr(t, err)
	if binding.Alias != "My Desk" {
		t.Errorf("alias = %q, want it trimmed", binding.Alias)
	}
	if bindings.rows[binding.AccountID].Alias != "My Desk" {
		t.Errorf("the stored alias is %q", bindings.rows[binding.AccountID].Alias)
	}

	var payload model.CreateAccountPayload
	pub.one(t).payload(t, &payload)
	if payload.AccountID != binding.AccountID {
		t.Error("the published account id is not the bound one")
	}
}

// TestProvisionRefusesADuplicateAliasForTheSameUser before publishing: fxts_trading
// would have created an account the gateway then refuses to name, and a collision
// discovered after the publish is a half-made account.
func TestProvisionRefusesADuplicateAliasForTheSameUser(t *testing.T) {
	userID := uuid.New()
	provisioner, _, _, pub := newProvisioner()

	if _, err := provisioner.Provision(context.Background(), userID, "Main", "1000"); err != nil {
		t.Fatalf("first Provision: %v", err)
	}
	_, err := provisioner.Provision(context.Background(), userID, "MAIN", "1000")
	if !is(err, ErrAliasTaken) {
		t.Errorf("second Provision with the same name across case = %v, want ErrAliasTaken", err)
	}
	if len(pub.sent) != 1 {
		t.Errorf("%d commands published, want the colliding one never to reach the topic", len(pub.sent))
	}

	// Another user may have an account of the same name: uniqueness is per user.
	other := uuid.New()
	if _, err := provisioner.Provision(context.Background(), other, "Main", "1000"); err != nil {
		t.Errorf("another user's Provision with the same alias = %v, want success", err)
	}
}

// TestProvisionRefusesAnUnknownUser: the binding's user_id is a foreign key, so a
// user that does not exist is refused by the database rather than recorded.
func TestProvisionRefusesAnUnknownUser(t *testing.T) {
	provisioner, _, _, pub := newProvisioner()
	bindings := &fakeBindings{rows: map[uuid.UUID]model.AccountBinding{}, fail: repo.ErrNoUser}

	provisioner.bindings = bindings
	_, err := provisioner.Provision(context.Background(), uuid.New(), "Main", "1000")
	if err == nil {
		t.Fatal("Provision for a user with no row succeeded, want an error")
	}
	if !is(err, ErrUserNotFound) {
		t.Errorf("a missing user = %v, want ErrUserNotFound: the binding's user_id is a foreign key", err)
	}
	if len(pub.sent) != 0 {
		t.Error("an account for a nonexistent user was published")
	}
}

// TestIsProvisioned is what cmd/accountctl waits on: the command travels through a
// topic, so the account exists in fxts_trading only once that side consumed it.
func TestIsProvisioned(t *testing.T) {
	accountID := uuid.New()
	provisioner, _, trading, _ := newProvisioner()

	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Status: "ACTIVE"}
	provisioned, err := provisioner.IsProvisioned(context.Background(), accountID)
	if err != nil || !provisioned {
		t.Errorf("IsProvisioned = %v %v, want true once trading has the row", provisioned, err)
	}

	provisioned, err = provisioner.IsProvisioned(context.Background(), uuid.New())
	if err != nil || provisioned {
		t.Errorf("IsProvisioned for an unknown id = %v %v, want false and no error", provisioned, err)
	}

	trading.fail = errors.New("connection refused")
	if _, err := provisioner.IsProvisioned(context.Background(), accountID); !is(err, ErrTradingDown) {
		t.Errorf("IsProvisioned with the view unreachable = %v, want ErrTradingDown", err)
	}
}

// TestProvisionOnlyReadsTheViewItNeeds: provisioning never reads the order views,
// so cmd/accountctl can run against a deployment whose read-only role has only
// been granted what the script needs.
func TestProvisionOnlyReadsTheViewItNeeds(t *testing.T) {
	provisioner, _, trading, _ := newProvisioner()

	if _, err := provisioner.Provision(context.Background(), uuid.New(), "Main", "1000"); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if trading.calls != 0 {
		t.Errorf("Provision read fxts_trading %d times, want 0: the account appears only after IsProvisioned", trading.calls)
	}
}

func TestNewProvisionerRequiresItsSeams(t *testing.T) {
	bindings, trading := newFakeBindings(), newFakeTrading()

	if _, err := NewProvisioner(bindings, trading, &fakePublisher{}, ""); err == nil {
		t.Error("NewProvisioner with no topic accepted, want an error: an account nobody can be told about is worse than no account")
	}
	if _, err := NewProvisioner(bindings, trading, nil, "fx.accounts"); err == nil {
		t.Error("NewProvisioner with no publisher accepted, want an error")
	}
}
