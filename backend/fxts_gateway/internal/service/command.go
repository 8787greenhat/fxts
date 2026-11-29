package service

import (
	"context"
	"fmt"
	"fxts_gateway/internal/metrics"
	"fxts_gateway/internal/model"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// publish sends one command and waits for the broker's ack.
//
// command_id is minted by fxts_common's wire, fresh, and never returned: it is the
// key fxts_trading uses to answer "duplicate", not a handle a client retries with.
// A caller that never saw its 202 has nothing to correlate a retry against, so a
// resent request is a second order — see docs/adr/fxts_gateway/0003.
//
// The timestamp is the contract's own, stamped from this process's clock at the
// moment the command is built: a gateway that stamped it differently is a gateway
// whose commands trading answers as STALE_COMMAND.
func (p *commandPublisher) publish(ctx context.Context, topic string, c command) error {
	cmd, err := wire.NewCommand(c.Type, c.Source, c.Payload)
	if err != nil {
		return fmt.Errorf("service: cannot build the %s command: %w", c.Type, err)
	}
	value, err := cmd.Marshal()
	if err != nil {
		metrics.Publish(string(c.Type), "failed")
		return fmt.Errorf("service: cannot render the %s envelope: %w", c.Type, err)
	}

	// The key is the account id, which is what keeps one account's commands in
	// order on one partition — the same rule fxts_trading's consumers rely on.
	msg := broker.Message{
		Topic:   topic,
		Key:     c.AccountID.String(),
		Value:   value,
		Headers: commandHeaders(cmd, c.AccountID),
	}

	if err := p.pub.Produce(ctx, []broker.Message{msg}); err != nil {
		metrics.Publish(string(c.Type), "failed")
		logger.L.Error("service: publish failed",
			"topic", topic, "command_id", cmd.CommandID.String(), "command_type", string(c.Type),
			"user_id", c.UserID.String(), "account_id", c.AccountID.String(), "error", err.Error())
		return fmt.Errorf("%w: %w", ErrPublishFailed, err)
	}
	metrics.Publish(string(c.Type), "published")

	fields := []any{
		"topic", topic,
		"command_id", cmd.CommandID.String(),
		"command_type", string(c.Type),
		"source", c.Source,
		"user_id", c.UserID.String(),
		"account_id", c.AccountID.String(),
	}
	for _, f := range c.LogFields {
		fields = append(fields, f)
	}
	logger.L.Info("service: command published", fields...)
	return nil
}

// commandHeaders are the metadata carried alongside the command bytes: what the
// command is, who issued it, and when it was stamped. fxts_trading parses the value
// and does not need these, but a human reading the topic does — and the account id
// is the message key, so this is where the key and the header cannot drift. The
// source is the caller's role as this service last read it, which is where a
// command's provenance comes from. See docs/adr/fxts_gateway/0004.
func commandHeaders(cmd wire.Command, accountID uuid.UUID) map[string]string {
	return map[string]string{
		"command_id":   cmd.CommandID.String(),
		"command_type": string(cmd.CommandType),
		"source":       cmd.Source,
		"account_id":   accountID.String(),
		"timestamp":    cmd.Timestamp.Time().UTC().Format(time.RFC3339Nano),
	}
}

// sourceForRole is the whole source vocabulary this service can produce. Unknown
// roles are an error rather than a guess: recording a made-up source would put a
// lie in fxts_trading's audit trail. The names are the contract's, so a demotion and
// a suspension answer the same words trading checks (docs/adr/fxts_gateway/0004).
func sourceForRole(role string) (string, error) {
	switch role {
	case model.RoleUser:
		return wire.SourceGatewayUser, nil
	case model.RoleAdmin:
		return wire.SourceGatewayAdmin, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrRoleUnknown, role)
	}
}
