package pulsar

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// admin is the broker's HTTP admin API, used for the two facts the Pulsar client
// cannot answer: whether a topic exists, and how far behind a subscription is.
//
// It is a hand-rolled HTTP client rather than a dependency. The Go client ships
// no admin package in the version this service uses, and the surface needed here
// is two GETs — a topic's metadata and a topic's stats — so a third module would
// buy nothing.
//
// There is no authentication. Trading's Pulsar profile runs unauthenticated, and
// a token-protected cluster needs its own decision about where a token comes
// from; refusing to guess that here is the same reasoning config.go applies to
// everything else.
type admin struct {
	baseURL string
	client  *http.Client
}

// adminTimeout bounds one admin request. Lag polling runs on its own goroutine,
// so a slow admin API delays a metric and nothing else; the gate is the one place
// it holds up a startup, and five seconds there is a startup message an operator
// can read rather than a hang.
const adminTimeout = 5 * time.Second

// errorBodyLimit caps how much of a broker's error body is repeated back. Pulsar
// puts the actionable part — `Topic not found`, `Namespace does not exist` — in
// the first line.
const errorBodyLimit = 200

func newAdmin(baseURL string) *admin {
	return &admin{
		baseURL: baseURL,
		client:  &http.Client{Timeout: adminTimeout},
	}
}

// adminReply is one admin response, with the broker's explanation already read.
//
// The reason is read eagerly because the only thing a non-200 is kept for is
// naming it in an error, and a body nobody drains is a connection nobody reuses.
type adminReply struct {
	status int
	// note is the status plus the broker's own reason, ready to put in an error.
	note string
	// body is non-nil only for a 200, and the caller closes it.
	body io.ReadCloser
}

// healthy asks the broker's health endpoint.
//
// A broker that answers the Pulsar protocol but not its admin API is still
// usable for producing, so this is a gate on the gate: without it, the topic check
// below would report every topic as missing on a broker that is merely not
// answering HTTP.
func (a *admin) healthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	reply, err := a.get(ctx, "/admin/v2/brokers/health")
	if err != nil {
		return fmt.Errorf("pulsar: broker admin not reachable at %s: %w", a.baseURL, err)
	}
	// Pulsar answers 204 here; some builds answer 200 with an empty body.
	if reply.status != http.StatusNoContent && reply.status != http.StatusOK {
		return fmt.Errorf("pulsar: broker admin at %s answered %s", a.baseURL, reply.note)
	}
	return nil
}

// exists reports whether the topic is one the broker knows.
//
// It deliberately asks for metadata rather than subscribing or producing: both of
// those conjure a topic when the namespace allows auto-creation, which is exactly
// what the startup gate exists to refuse.
func (a *admin) exists(ctx context.Context, topic TopicName) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	reply, err := a.get(ctx, topic.adminPath()+"/metadata")
	if err != nil {
		return false, fmt.Errorf("pulsar: topic metadata for %s: %w", topic, err)
	}
	if reply.status == http.StatusNotFound {
		// 404 is the broker's honest answer for a topic nobody created, and the
		// only answer here that means "missing" rather than "cannot tell".
		return false, nil
	}
	if reply.status != http.StatusOK {
		return false, fmt.Errorf("pulsar: topic metadata for %s: %s", topic, reply.note)
	}
	return true, nil
}

// subscriptionStats is the part of a subscription's stats this service reports.
type subscriptionStats struct {
	// MsgBacklog is the messages this subscription has not acknowledged. That is
	// the Pulsar analogue of records behind a high watermark: it counts what this
	// instance still has to work through, including anything redelivered after a
	// nack.
	MsgBacklog int64 `json:"msgBacklog"`
}

// topicStats is the part of a topic's stats this service reads.
//
// A partitioned topic aggregates its partitions at the top level and also carries
// them per partition under `topics`. Reading both, and preferring the aggregate,
// is what keeps this correct across broker versions that differ in which of the
// two they populate.
type topicStats struct {
	Subscriptions map[string]subscriptionStats `json:"subscriptions"`
	Topics        map[string]topicStats        `json:"topics"`
}

// backlog reports how many messages this subscription is behind on this topic.
//
// The second result distinguishes "the broker named our subscription and it is at
// zero" from "the broker named no such subscription yet". Only the first is a
// measurement: reporting a subscription that does not exist as zero lag would
// make a consumer that never subscribed look caught up, which is the same lie this
// service refuses on Kafka.
func (a *admin) backlog(ctx context.Context, topic TopicName, subscription string) (int64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	reply, err := a.get(ctx, topic.adminPath()+"/stats")
	if err != nil {
		return 0, false, fmt.Errorf("pulsar: topic stats for %s: %w", topic, err)
	}
	if reply.status == http.StatusNotFound {
		// The topic existed at the gate and is gone now. That is a finding, not a
		// measurement, so it is reported as one.
		return 0, false, fmt.Errorf("pulsar: topic %s no longer exists", topic)
	}
	if reply.status != http.StatusOK {
		return 0, false, fmt.Errorf("pulsar: topic stats for %s: %s", topic, reply.note)
	}
	defer reply.body.Close()

	var stats topicStats
	if err := json.NewDecoder(reply.body).Decode(&stats); err != nil {
		return 0, false, fmt.Errorf("pulsar: topic stats for %s: %w", topic, err)
	}

	if sub, ok := stats.Subscriptions[subscription]; ok {
		return sub.MsgBacklog, true, nil
	}
	// No top-level entry: sum the per-partition stats instead, which is the same
	// aggregate the top level would have carried.
	var total int64
	found := false
	for _, part := range stats.Topics {
		if sub, ok := part.Subscriptions[subscription]; ok {
			total += sub.MsgBacklog
			found = true
		}
	}
	return total, found, nil
}

func (a *admin) get(ctx context.Context, path string) (adminReply, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.baseURL+path, nil)
	if err != nil {
		return adminReply{}, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return adminReply{}, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))
		_ = resp.Body.Close()
		note := resp.Status
		if text := strings.TrimSpace(string(body)); text != "" {
			note += ": " + text
		}
		return adminReply{status: resp.StatusCode, note: note}, nil
	}
	return adminReply{status: resp.StatusCode, body: resp.Body}, nil
}
