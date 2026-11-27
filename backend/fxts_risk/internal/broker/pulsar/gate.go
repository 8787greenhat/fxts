package pulsar

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"fxts_risk/internal/broker"
)

// Gate checks that the broker's admin API answers and that every topic this
// service needs already exists, and returns an error naming what is missing.
// When they all exist it returns them as the set a Producer may publish to
// (broker.Topics): the check at startup is what makes a producer's later refusal
// possible, so nothing in this process can ask a broker for a topic nobody created.
//
// It runs once at startup and nothing else, for the same reason Kafka's does: a
// risk engine that starts without a price feed, or without somewhere to send a
// close, is a process that looks healthy while watching nothing
// (docs/adr/0005-the-service-refuses-to-start-rather-than-reporting-readiness).
//
// The admin URL is asked rather than derived from the `pulsar://` endpoint: the
// two are different ports on a different protocol, and guessing one from the
// other is the kind of default config.go refuses.
//
// Partition counts are read, but only to ask the broker the right question — a
// partitioned topic answers about its partitions and nothing at its own name. They
// are not checked against anything: the topics are trading's to create, and the
// contract says what they carry rather than how they are spread.
func Gate(ctx context.Context, adminURL string, topics []string) (*broker.Topics, error) {
	a := newAdmin(adminURL)
	if err := a.healthy(ctx); err != nil {
		return nil, err
	}

	var missing []string
	// The set carries both spellings of each name — as configured, and as the
	// broker's full topic name — so a caller that hands an adapter either one is
	// still held to what was checked.
	verified := append([]string{}, topics...)
	for _, t := range topics {
		// A topic name this service cannot parse is a misconfiguration, and it is
		// reported as itself rather than as a topic the broker happens to be
		// missing.
		name, err := ParseTopic(t)
		if err != nil {
			return nil, err
		}
		ok, err := a.exists(ctx, name)
		if err != nil {
			return nil, err
		}
		if !ok {
			missing = append(missing, name.String())
		}
		verified = append(verified, name.String())
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		// Both of trading's profiles create these before anything starts: a one-shot
		// under the pulsar profile, the same job under its kafka profile. They are
		// trading's topics, and a subscribe or a send here would create one instead —
		// a topic nobody publishes to, watched by a process that reports itself
		// healthy.
		return nil, fmt.Errorf("pulsar: topics do not exist: %s — fxts_trading creates them before this service starts, "+
			"and this service will not let a client conjure empty ones nobody publishes to",
			strings.Join(missing, ", "))
	}
	return broker.NewTopics(verified...), nil
}
