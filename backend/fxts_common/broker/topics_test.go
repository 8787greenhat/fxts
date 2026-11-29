package broker

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// The set a Gate confirmed is the only thing that says a topic may be written to, so
// what it knows and what it does not know is the whole rule (docs/adr/fxts_common/0003).
func TestTopicsKnowsTheNamesItWasGiven(t *testing.T) {
	set := NewTopics("fx.orders", "fx.trades")
	require.True(t, set.Has("fx.orders"))
	require.True(t, set.Has("fx.trades"))
	require.False(t, set.Has("fx.quotes"), "a name nobody confirmed is not in the set")
	require.False(t, set.Has(""), "and neither is the empty name, which is what an unset topic variable reads as")

	// Duplicate names are the same topic.
	dup := NewTopics("fx.orders", "fx.orders")
	require.True(t, dup.Has("fx.orders"))

	// An empty set knows nothing, which is a producer that is gated on nothing: it
	// refuses everywhere rather than publishing somewhere.
	empty := NewTopics()
	require.False(t, empty.Has("fx.orders"))
	require.False(t, empty.Has(""))

	// The names are compared exactly: a broker's topic names are case-sensitive, and
	// a set that matched loosely would let a typo read a different topic.
	require.False(t, set.Has("FX.ORDERS"))
	require.False(t, set.Has(" fx.orders"))
	require.False(t, set.Has("fx.orders "))
}

// A producer that was never gated holds a nil set. Publishing anywhere would be
// publishing to a topic nobody confirmed, so a nil set knows nothing.
func TestANilSetKnowsNoTopic(t *testing.T) {
	var set *Topics
	require.False(t, set.Has("fx.orders"))
	require.False(t, set.Has(""), "and it does not panic, because the refusal is the point")
}

// The refusal has to name the remedy, because the person reading it needs to know who
// creates topics: an operator or a one-shot job, never this process.
func TestErrTopicNotVerifiedSaysWhoCreatesTopics(t *testing.T) {
	require.Error(t, ErrTopicNotVerified)
	require.Contains(t, ErrTopicNotVerified.Error(), "does not create topics")
	require.Contains(t, ErrTopicNotVerified.Error(), "create it before starting")
	require.Contains(t, ErrTopicNotVerified.Error(), "docs/adr/fxts_common/0003",
		"and it points at the contract, because the fix is not in this process")

	// It is one error, so an adapter's wrapping still answers errors.Is: this is how a
	// main says "the same thing three adapters refused for the same reason".
	wrapped := fmt.Errorf("kafka: produce fx.orders: %w", ErrTopicNotVerified)
	require.ErrorIs(t, wrapped, ErrTopicNotVerified)
}
