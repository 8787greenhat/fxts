package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
	"uuid"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/model"
)

// commandPublisher renders an envelope and sends it to one topic. Every write this
// service makes goes through here, so there is one place that decides what a
// command looks like on the wire and what gets logged about it.
type commandPublisher struct {
	pub   publisher
	clock func() time.Time
}

func newCommandPublisher(pub publisher, clock func() time.Time) *commandPublisher {
	if clock == nil {
		clock = time.Now
	}
	return &commandPublisher{pub: pub, clock: clock}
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

// publish sends one command and waits for the broker's ack.
//
// command_id is minted here, fresh, and never returned: it is the key
// fxts_trading uses to answer "duplicate", not a handle a client retries with. A
// caller that never saw its 202 has nothing to correlate a retry against, so a
// resent request is a second order — see docs/adr/0003.
func (p *commandPublisher) publish(ctx context.Context, topic string, c command) error {
	payload, err := json.Marshal(c.Payload)
	if err != nil {
		return fmt.Errorf("service: cannot render the %s payload: %w", c.Type, err)
	}

	commandID := uuid.NewV7()
	env := model.Envelope{
		CommandID:   commandID.String(),
		CommandType: c.Type,
		Source:      c.Source,
		Timestamp:   p.clock().UnixNano(),
		Payload:     payload,
	}
	value, err := env.Bytes()
	if err != nil {
		return fmt.Errorf("service: cannot render the %s envelope: %w", c.Type, err)
	}

	// The key is the account id, which is what keeps one account's commands in
	// order on one partition — the same rule fxts_trading's consumers rely on.
	msg := broker.Message{
		Key:     []byte(c.AccountID.String()),
		Value:   value,
		Headers: broker.EnvelopeHeaders(env, c.AccountID),
	}

	if err := p.pub.Publish(ctx, topic, msg); err != nil {
		logger.L.Error("service: publish failed",
			"topic", topic, "command_id", commandID.String(), "command_type", c.Type,
			"user_id", c.UserID.String(), "account_id", c.AccountID.String(), "error", err.Error())
		return fmt.Errorf("%w: %w", ErrPublishFailed, err)
	}

	fields := []any{
		"topic", topic,
		"command_id", commandID.String(),
		"command_type", c.Type,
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

// sourceForRole is the whole source vocabulary this service can produce. Unknown
// roles are an error rather than a guess: recording a made-up source would put a
// lie in fxts_trading's audit trail.
func sourceForRole(role string) (string, error) {
	switch role {
	case model.RoleUser:
		return model.SourceGatewayUser, nil
	case model.RoleAdmin:
		return model.SourceGatewayAdmin, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrRoleUnknown, role)
	}
}
