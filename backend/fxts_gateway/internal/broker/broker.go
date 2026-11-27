// Package broker is the transport seam. The gateway publishes commands and
// consumes the topics that answer them: order commands and account provisioning
// go out, trade events and quote batches come in as the two live streams.
//
// Everything above this package speaks broker.Message on the way out and
// broker.Inbound on the way in. Which driver answers — Kafka/Redpanda or Pulsar —
// is chosen by MQ_KIND, exactly as fxts_trading chooses its own, and neither of
// them may know which one it got.
package broker

import (
	"context"
	"errors"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
)

// ErrTopicMissing says the configured topic does not exist on the cluster. It is a
// startup failure rather than a request failure: the gateway cannot publish without
// it, and a silent auto-create would leave the topic with the broker's default
// partition count, which is not the number the trading service was deployed with.
var ErrTopicMissing = errors.New("broker: topic does not exist")

// Kind selects the driver.
type Kind string

const (
	KindKafka  Kind = "kafka"
	KindPulsar Kind = "pulsar"
)

// Message is one command on its way out, already rendered as wire bytes. Key is the
// account id: it is what keeps every command for one account on one partition.
type Message struct {
	Key     []byte
	Value   []byte
	Headers map[string]string
}

// Producer publishes commands to one topic and answers whether that topic exists.
//
// TopicExists is a distinct question from "can I publish": both drivers reject a
// publish of a missing topic, but neither says so in a way a caller can map to a
// stable HTTP code. Checking once at startup turns a misconfigured deployment into a
// message a human can read.
type Producer interface {
	Publish(ctx context.Context, topic string, msg Message) error
	TopicExists(ctx context.Context, topic string) (bool, error)
	Close() error
}

// New builds the driver named by kind.
func New(kind Kind, kafkaBrokers []string, pulsarURL string) (Producer, error) {
	switch kind {
	case KindKafka:
		return newKafka(kafkaBrokers)
	case KindPulsar:
		return newPulsar(pulsarURL)
	default:
		return nil, errors.New("broker: MQ_KIND must be kafka or pulsar")
	}
}

// EnvelopeHeaders are the metadata carried alongside the command bytes: what the
// command is, who issued it, and when it was stamped. fxts_trading parses the value
// and does not need these, but a human reading the topic does — and the account id
// is the message key, so this is where the key and the header cannot drift. The
// source is the caller's role as this service last read it, which is where a
// command's provenance comes from. See docs/adr/0004.
func EnvelopeHeaders(env model.Envelope, accountID uuid.UUID) map[string]string {
	return map[string]string{
		"command_id":   env.CommandID,
		"command_type": env.CommandType,
		"source":       env.Source,
		"account_id":   accountID.String(),
		"timestamp":    time.Unix(0, env.Timestamp).UTC().Format(time.RFC3339Nano),
	}
}
