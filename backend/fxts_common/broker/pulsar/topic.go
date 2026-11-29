package pulsar

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Pulsar standalone's own tenant and namespace, which is what trading's dev stack
// creates its topics in. A real cluster names topics in full — trading's
// docs/fxts_trading/DEPLOY.md creates `persistent://fx/trading/fx.orders` — so these are a
// dev default rather than a guess about the deployment.
const (
	defaultTenant    = "public"
	defaultNamespace = "default"
)

// TopicName is a Pulsar topic named completely: tenant, namespace and the name
// within that namespace.
//
// A configured topic may be bare (`fx.orders`, which is what the service's
// TOPIC_* variables hold) or full. Both spellings have to reach the same topic
// through the broker's admin API, which only speaks the full name, so the
// expansion happens once here rather than at each call site.
type TopicName struct {
	Tenant    string
	Namespace string
	// Name is the topic within its namespace, without the `-partition-N` suffix a
	// partitioned topic's individual partitions carry. Subscriptions and stats are
	// taken on the whole topic, so the service never needs the suffix.
	Name string
}

// ParseTopic expands a configured topic name.
//
// It is exported because the expansion is not only this package's business: whoever
// removes a subscription through the admin API has to ask for the same topic the
// adapter subscribed to, and a bare configured name is not what the broker answers on.
//
// Anything with a scheme other than `persistent://` is refused rather than
// converted. A non-persistent topic's cursor does not survive the broker
// restarting, and the service's whole acknowledgment model — ack after the
// decision, redelivery otherwise — depends on the cursor being there when the
// process comes back.
func ParseTopic(topic string) (TopicName, error) {
	rest, full := strings.CutPrefix(topic, "persistent://")
	if !full && strings.Contains(topic, "://") {
		return TopicName{}, fmt.Errorf("pulsar: topic %q is not a persistent topic: "+
			"the cursor here has to survive a broker restarting", topic)
	}

	parts := strings.Split(rest, "/")
	switch len(parts) {
	case 1:
		if parts[0] == "" {
			return TopicName{}, errors.New("pulsar: topic name is empty")
		}
		return TopicName{Tenant: defaultTenant, Namespace: defaultNamespace, Name: parts[0]}, nil
	case 3:
		if parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return TopicName{}, fmt.Errorf("pulsar: topic %q has an empty tenant, namespace or name", topic)
		}
		return TopicName{Tenant: parts[0], Namespace: parts[1], Name: parts[2]}, nil
	default:
		return TopicName{}, fmt.Errorf("pulsar: topic %q must be a bare name or tenant/namespace/name", topic)
	}
}

// String is the full topic name, which is what an operator needs to see in an
// error: the bare name they configured is not what the broker was asked about.
func (t TopicName) String() string {
	return "persistent://" + t.Tenant + "/" + t.Namespace + "/" + t.Name
}

// partition names one partition of this topic. The broker's admin API serves a
// partitioned topic's stats only under these names, so reading the whole topic's
// backlog means reading these.
func (t TopicName) partition(i int) TopicName {
	return TopicName{Tenant: t.Tenant, Namespace: t.Namespace, Name: t.Name + "-partition-" + strconv.Itoa(i)}
}

// AdminPath is where the broker's HTTP admin API serves this topic. Each segment
// is escaped because a namespace name is chosen by whoever created it.
func (t TopicName) AdminPath() string {
	return "/admin/v2/persistent/" +
		url.PathEscape(t.Tenant) + "/" +
		url.PathEscape(t.Namespace) + "/" +
		url.PathEscape(t.Name)
}
