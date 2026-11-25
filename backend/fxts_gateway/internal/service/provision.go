package service

import (
	"context"
	"fmt"
	"uuid"

	"fxts_gateway/internal/model"
)

// Provisioner creates trading accounts. It is not an HTTP endpoint: an account id
// has to reach fxts_trading on a topic before it means anything there, so the
// decision of what an account is called and what it starts with belongs to the
// operator who runs cmd/accountctl, not to a caller with a token. See docs/adr/0001.
type Provisioner struct {
	bindings bindingStore
	trading  tradingReader
	commands *commandPublisher
	topic    string
}

func NewProvisioner(bindings bindingStore, trading tradingReader, pub publisher, topic string) (*Provisioner, error) {
	if topic == "" {
		return nil, fmt.Errorf("service: an account topic is required")
	}
	if pub == nil {
		return nil, fmt.Errorf("service: a publisher is required")
	}
	return &Provisioner{
		bindings: bindings,
		trading:  trading,
		commands: newCommandPublisher(pub, nil),
		topic:    topic,
	}, nil
}

// Provision mints an account id, records who owns it, and publishes the command
// that makes it exist in fxts_trading.
//
// The binding is written first on purpose. If the publish fails afterwards the
// binding stands and is reported: an account the gateway knows about but trading
// has no row for shows as unprovisioned in GET /accounts, which is the truth a
// maintainer can act on. Removing the binding instead would delete the only record
// of what needs republishing, and the id is not something a user can see anyway.
func (p *Provisioner) Provision(ctx context.Context, userID uuid.UUID, alias, balance string) (model.AccountBinding, error) {
	trimmed, err := validateAlias(alias)
	if err != nil {
		return model.AccountBinding{}, err
	}
	seed, err := validateBalance(balance)
	if err != nil {
		return model.AccountBinding{}, err
	}

	// Minted here because the same uuid has to be this service's primary key and
	// fxts_trading's: there is exactly one place allowed to choose it.
	accountID := uuid.NewV7()

	binding, err := p.bindings.Bind(ctx, accountID, userID, trimmed)
	if err != nil {
		return model.AccountBinding{}, storeErr(err)
	}

	err = p.commands.publish(ctx, p.topic, command{
		Type:      model.CmdCreateAccount,
		Source:    model.SourceAccountCtl,
		UserID:    userID,
		AccountID: accountID,
		Payload: model.CreateAccountPayload{
			UserID:    userID,
			AccountID: accountID,
			Balance:   seed,
		},
	})
	if err != nil {
		return binding, fmt.Errorf("%w: the account is bound to this user but was not published; it will read as unprovisioned until the command is sent again (account_id=%s)", err, accountID)
	}
	return binding, nil
}

// IsProvisioned reports whether fxts_trading has created the account yet. The
// command travels through a topic, so this is true only after that side consumed
// it — which is why cmd/accountctl waits rather than assuming.
func (p *Provisioner) IsProvisioned(ctx context.Context, accountID uuid.UUID) (bool, error) {
	states, err := p.trading.AccountStates(ctx, []uuid.UUID{accountID})
	if err != nil {
		return false, tradingErr(err)
	}
	_, ok := states[accountID]
	return ok, nil
}
