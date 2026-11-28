// Package metrics is the naming convention this family publishes under, and the
// registry each service declares its own numbers in.
//
// Every name is fxts_<service>_<metric>: one namespace for the family, so a
// dashboard or an alert can select the whole system, and the service in the name,
// so two services never publish the same gauge about different things. The service
// part is not a label — a label per service would let a scrape of one instance
// answer for another that is not running.
//
// Suffixes follow Prometheus: _total on counters, base units (seconds, bytes) on
// everything else, and no unit in a gauge that is a count. Labels stay coarse on
// purpose: a label per account or per symbol makes /metrics the thing that runs out
// of memory, which is a worse failure than not knowing which account drifted.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Namespace is the prefix every metric in this family carries.
const Namespace = "fxts"

// Name builds the Prometheus name for one of a service's metrics:
// Name("trading", "commands_executed_total") is fxts_trading_commands_executed_total.
//
// It is a function rather than a prefix on each declaration because a name typed by
// hand in three services is a name three services can spell differently.
func Name(service, metric string) string {
	return Namespace + "_" + service + "_" + metric
}

// NewRegistry returns a registry of the service's own rather than Prometheus'
// default one, so the set published at /metrics is exactly the set the service
// declared, and so a test can build a registry and read it back.
func NewRegistry() *prometheus.Registry { return prometheus.NewRegistry() }
