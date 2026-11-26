package pulsar

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TOPIC_* are bare names, which is what trading's dev stack creates its topics in.
// The admin API only speaks the full name, so the expansion is what makes the gate
// ask the broker about the topic trading actually made — and saying the full name
// in an error is what makes a cluster with a different tenant readable.
func TestBareTopicExpandsToTheDefaultTenantAndNamespace(t *testing.T) {
	name, err := ParseTopic("fx.trades")
	require.NoError(t, err)
	require.Equal(t, TopicName{Tenant: "public", Namespace: "default", Name: "fx.trades"}, name)
	require.Equal(t, "persistent://public/default/fx.trades", name.String())
	require.Equal(t, "/admin/v2/persistent/public/default/fx.trades", name.AdminPath())
}

// A cluster that names topics fully is spelled fully here as well rather than
// expanded twice: re-wrapping `persistent://fx/trading/fx.orders` in
// public/default would ask the broker about a topic nobody created, and the gate
// would report it missing.
func TestFullyQualifiedNameIsKeptAsGiven(t *testing.T) {
	name, err := ParseTopic("persistent://fx/trading/fx.orders")
	require.NoError(t, err)
	require.Equal(t, TopicName{Tenant: "fx", Namespace: "trading", Name: "fx.orders"}, name)
	require.Equal(t, "persistent://fx/trading/fx.orders", name.String())
	require.Equal(t, "/admin/v2/persistent/fx/trading/fx.orders", name.AdminPath())
}

// A non-persistent topic's cursor does not survive the broker restarting, and this
// service's whole acknowledgment model — ack after the decision, redelivery
// otherwise — depends on that cursor being there when the process comes back.
func TestNonPersistentTopicIsRefused(t *testing.T) {
	_, err := ParseTopic("non-persistent://public/default/fx.quotes")
	require.ErrorContains(t, err, "not a persistent topic")

	_, err = ParseTopic("persistent://public/default/fx.quotes")
	require.NoError(t, err)
}

// A name the broker would never answer is a misconfiguration, and it is reported as
// one rather than as a topic the broker happens to be missing.
func TestMalformedTopicNamesAreRefused(t *testing.T) {
	for _, topic := range []string{
		"",
		"persistent://",
		"persistent//public/default/fx.trades",
		"public/default",           // a namespace, not a topic
		"a/b/c/d",                  // too many segments
		"persistent///default/x",   // an empty tenant
		"persistent://fx//x",       // an empty namespace
		"persistent://fx/trading/", // an empty name
	} {
		_, err := ParseTopic(topic)
		require.Error(t, err, "%q is not a topic this service can ask about", topic)
	}
}

// Tenant and namespace names are chosen by whoever created them, so a segment with
// a character the path cannot carry must not become a different topic.
func TestAdminPathEscapesEachSegment(t *testing.T) {
	name := TopicName{Tenant: "fx ops", Namespace: "a/b", Name: "fx.orders"}
	require.Equal(t, "/admin/v2/persistent/fx%20ops/a%2Fb/fx.orders", name.AdminPath())
}

// A partitioned topic answers about its partitions and nothing at its own name, so
// naming one is how this service reads a partitioned topic's backlog. The tenant and
// namespace carry over rather than being re-defaulted: a partition of
// `fx/trading/fx.trades` is not a topic in `public/default`.
func TestPartitionKeepsTheTopicItBelongsTo(t *testing.T) {
	full, err := ParseTopic("persistent://fx/trading/fx.trades")
	require.NoError(t, err)
	require.Equal(t, "persistent://fx/trading/fx.trades-partition-0", full.partition(0).String())
	require.Equal(t, "/admin/v2/persistent/fx/trading/fx.trades-partition-5", full.partition(5).AdminPath())
}
