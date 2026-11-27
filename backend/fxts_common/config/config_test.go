package config

import (
	"net"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// Every name Platform reads, so a test cannot pick up a setting the surrounding
// process happens to have — and so an unset name really is unset.
func isolate(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"MQ_KIND", "KAFKA_BROKERS", "PULSAR_URL", "PULSAR_ADMIN_URL",
		"HOST", "DEBUG_PORT", "INSTANCE_ID",
	} {
		t.Setenv(name, "")
	}
}

// A deploy that names its broker names the endpoints that broker needs.
func TestKafkaDeployReadsItsBootstrapList(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "kafka:9092,kafka:9093")

	p, err := LoadPlatform("trading")
	require.NoError(t, err)
	require.Equal(t, "trading", p.Service)
	require.Equal(t, BrokerKafka, p.BrokerKind)
	require.Equal(t, []string{"kafka:9092", "kafka:9093"}, p.KafkaBrokers)
	require.True(t, p.HasMQ())
	require.True(t, p.IsKafka())
	require.False(t, p.IsPulsar())

	// The Pulsar names are irrelevant to a Kafka deploy: they are read, never used, and
	// they never make a Kafka deploy fail.
	t.Setenv("PULSAR_URL", "pulsar://unused:6650")
	again, err := LoadPlatform("trading")
	require.NoError(t, err)
	require.True(t, again.IsKafka())
	require.Equal(t, "pulsar://unused:6650", again.PulsarURL, "a name nobody uses is still recorded as what was set")
	require.Equal(t, p.KafkaBrokers, again.KafkaBrokers, "and the endpoints this kind dials are unaffected by it")
	require.NoError(t, again.RequireMQ())
}

// A single broker is the common case, and spaces around an entry are formatting.
func TestKafkaListIsTrimmedAndSplit(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", " kafka:9092 , kafka:9093 ")

	p, err := LoadPlatform("risk")
	require.NoError(t, err)
	require.Equal(t, []string{"kafka:9092", "kafka:9093"}, p.KafkaBrokers)

	// A mistyped list is fatal rather than a list of one: a bootstrap list with an
	// empty entry in it is a deploy that meant two brokers and configured one.
	t.Setenv("KAFKA_BROKERS", "kafka:9092,,kafka:9093")
	_, err = LoadPlatform("risk")
	require.ErrorContains(t, err, "KAFKA_BROKERS")
	require.ErrorContains(t, err, "empty entry")
}

// A Kafka deploy with no endpoints has nothing to dial, and defaulting it to a
// localhost broker is how a container silently connects to nothing.
func TestKafkaWithoutEndpointsIsFatal(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")

	p, err := LoadPlatform("trading")
	require.ErrorContains(t, err, "KAFKA_BROKERS")
	require.ErrorContains(t, err, "is not set")
	require.NotEmpty(t, p.Service, "what was read is still returned, so the failure can be logged with the service's name")
	require.Equal(t, BrokerKafka, p.BrokerKind)
}

// Pulsar needs both endpoints: the one it talks to and the admin API the startup gate
// asks whether the topics exist through (fxts_common/docs/adr/0009).
func TestPulsarNeedsItsAdminEndpointAsWellAsItsURL(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("PULSAR_URL", "pulsar://pulsar:6650")

	_, err := LoadPlatform("risk")
	require.ErrorContains(t, err, "PULSAR_ADMIN_URL")
	require.ErrorContains(t, err, "gate", "the refusal says why it is needed, because the fix is an operator's environment")

	t.Setenv("PULSAR_ADMIN_URL", "http://pulsar:8080")
	p, err := LoadPlatform("risk")
	require.NoError(t, err)
	require.Equal(t, BrokerPulsar, p.BrokerKind)
	require.Equal(t, "pulsar://pulsar:6650", p.PulsarURL)
	require.Equal(t, "http://pulsar:8080", p.PulsarAdminURL)
	require.True(t, p.IsPulsar())
	require.False(t, p.IsKafka())
	require.Nil(t, p.KafkaBrokers, "a Pulsar deploy reads no bootstrap list")

	t.Setenv("PULSAR_URL", "")
	_, err = LoadPlatform("risk")
	require.ErrorContains(t, err, "PULSAR_URL")
}

func TestPulsarEndpointsAreTrimmed(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("PULSAR_URL", "  pulsar://pulsar:6650\n")
	t.Setenv("PULSAR_ADMIN_URL", " http://pulsar:8080\t")

	p, err := LoadPlatform("gateway")
	require.NoError(t, err)
	require.Equal(t, "pulsar://pulsar:6650", p.PulsarURL, "a newline from a .env file is not part of an endpoint")
	require.Equal(t, "http://pulsar:8080", p.PulsarAdminURL)
}

// The kind is matched case-insensitively, because people write Kafka. A value that is
// present and wrong is never defaulted to the other transport: a mistyped kind that
// silently picked the other one is a process reading prices from somewhere nobody meant.
func TestTheKindIsMatchedLooselyAndRefusedStrictly(t *testing.T) {
	isolate(t)
	t.Setenv("KAFKA_BROKERS", "kafka:9092")
	for _, kind := range []string{"kafka", "Kafka", "KAFKA", " kafka ", "\tkafka\n"} {
		t.Setenv("MQ_KIND", kind)
		p, err := LoadPlatform("trading")
		require.NoError(t, err, "%q", kind)
		require.Equal(t, BrokerKafka, p.BrokerKind, "%q", kind)
	}

	t.Setenv("PULSAR_URL", "pulsar://pulsar:6650")
	t.Setenv("PULSAR_ADMIN_URL", "http://pulsar:8080")
	for _, kind := range []string{"pulsar", "Pulsar", "PULSAR"} {
		t.Setenv("MQ_KIND", kind)
		p, err := LoadPlatform("gateway")
		require.NoError(t, err, "%q", kind)
		require.True(t, p.IsPulsar(), "%q", kind)
	}

	for _, kind := range []string{"rabbit", "kafkaa", "kafka1", "redis", "pulsa r", "kafka,pulsar", "both"} {
		t.Setenv("MQ_KIND", kind)
		_, err := LoadPlatform("trading")
		require.ErrorContains(t, err, "MQ_KIND", "%q", kind)
		require.ErrorContains(t, err, kind, "and the refusal quotes what was set, because that is the typo")
	}

	// A kind that is only whitespace is an unset kind, not a mistyped one.
	t.Setenv("MQ_KIND", "   ")
	_, err := LoadPlatform("trading")
	require.ErrorContains(t, err, "MQ_KIND is not set")
}

// A service whose core API works without a broker loads without one, and says so.
func TestWithoutMQIsABrokerNobodyConfigured(t *testing.T) {
	isolate(t)

	p, err := LoadPlatform("gateway", WithoutMQ())
	require.NoError(t, err)
	require.Empty(t, p.BrokerKind)
	require.False(t, p.HasMQ(), "a deploy that left MQ_KIND out has no broker")
	require.False(t, p.IsKafka(), "and it is not kafka by default")
	require.False(t, p.IsPulsar())
	require.Nil(t, p.KafkaBrokers, "a broker nobody configured reads no bootstrap list")

	// It refuses a broker on the paths that need one, which is what a gateway that
	// answers a GET without a broker and a POST that fails on every request would be.
	require.ErrorContains(t, p.RequireMQ(), "MQ_KIND is not set")

	// Neither adapter is the default: an unset kind is neither of them, and picking
	// one silently is how a process ends up subscribing on the other transport.
	require.False(t, p.IsKafka(), "an unset kind is not kafka, it is a deploy that left MQ_KIND out")
	require.False(t, p.IsPulsar())
}

// WithoutMQ leaves the broker optional; it does not make a mistyped kind acceptable.
func TestWithoutMQStillRefusesAMistypedKind(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafak")
	_, err := LoadPlatform("gateway", WithoutMQ())
	require.ErrorContains(t, err, "MQ_KIND")
	require.ErrorContains(t, err, "kafak")
}

// A kind named without its endpoints is an error even under WithoutMQ: naming a
// transport is a deploy that meant to use it.
func TestWithoutMQStillRequiresTheEndpointsItNamed(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	_, err := LoadPlatform("gateway", WithoutMQ())
	require.ErrorContains(t, err, "KAFKA_BROKERS")

	t.Setenv("MQ_KIND", "pulsar")
	t.Setenv("PULSAR_URL", "pulsar://pulsar:6650")
	_, err = LoadPlatform("gateway", WithoutMQ())
	require.ErrorContains(t, err, "PULSAR_ADMIN_URL")

	t.Setenv("PULSAR_ADMIN_URL", "http://pulsar:8080")
	p, err := LoadPlatform("gateway", WithoutMQ())
	require.NoError(t, err)
	require.True(t, p.HasMQ())
	require.NoError(t, p.RequireMQ())
}

// RequireMQ is the question a service asks before it serves anything that publishes or
// streams, and it answers on a Platform built by hand as well as one loaded.
func TestRequireMQIsAboutTheStructNotTheEnvironment(t *testing.T) {
	require.NoError(t, Platform{BrokerKind: BrokerKafka, KafkaBrokers: []string{"kafka:9092"}}.RequireMQ())
	require.NoError(t, Platform{
		BrokerKind: BrokerPulsar, PulsarURL: "pulsar://pulsar:6650", PulsarAdminURL: "http://pulsar:8080",
	}.RequireMQ())

	require.ErrorContains(t, Platform{}.RequireMQ(), "MQ_KIND")
	require.ErrorContains(t, Platform{BrokerKind: BrokerKafka}.RequireMQ(), "KAFKA_BROKERS")
	require.ErrorContains(t, Platform{BrokerKind: BrokerKafka, KafkaBrokers: []string{}}.RequireMQ(), "KAFKA_BROKERS")
	require.ErrorContains(t, Platform{BrokerKind: BrokerPulsar}.RequireMQ(), "PULSAR_URL")
	require.ErrorContains(t, Platform{BrokerKind: BrokerPulsar, PulsarURL: "pulsar://x"}.RequireMQ(), "PULSAR_ADMIN_URL")
	require.ErrorContains(t, Platform{BrokerKind: "rabbit"}.RequireMQ(), "MQ_KIND must be")
}

// The operational server is on its own port so the operational surface is never on the
// port callers reach, and each service's default differs because the three run in one
// compose project.
func TestDebugPortHasACallersOwnDefault(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	p, err := LoadPlatform("trading")
	require.NoError(t, err)
	require.Equal(t, "8090", p.DebugPort, "the family's default")

	p, err = LoadPlatform("gateway", WithDebugPort("8091"))
	require.NoError(t, err)
	require.Equal(t, "8091", p.DebugPort, "a service's own default, for the port its compose file publishes")

	t.Setenv("DEBUG_PORT", "9999")
	p, err = LoadPlatform("gateway", WithDebugPort("8091"))
	require.NoError(t, err)
	require.Equal(t, "9999", p.DebugPort, "an operator's setting wins over both")

	// A port an operator set to empty is a port they did not set.
	t.Setenv("DEBUG_PORT", "")
	p, err = LoadPlatform("gateway", WithDebugPort("8091"))
	require.NoError(t, err)
	require.Equal(t, "8091", p.DebugPort)
}

// HOST decides whom the operational server answers to, and binding everything is the
// default a container needs.
func TestHostDefaultsToEverythingAContainerNeeds(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	p, err := LoadPlatform("trading")
	require.NoError(t, err)
	require.Equal(t, "0.0.0.0", p.Host)
	require.Equal(t, "0.0.0.0:8090", p.DebugAddr())

	t.Setenv("HOST", "127.0.0.1")
	p, err = LoadPlatform("trading")
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:8090", p.DebugAddr(), "a service bound to localhost only stays bound to localhost only")

	// The address is joined the way net/http wants it, which for IPv6 means brackets.
	t.Setenv("HOST", "::1")
	p, err = LoadPlatform("trading")
	require.NoError(t, err)
	require.Equal(t, "[::1]:8090", p.DebugAddr())
	host, port, err := net.SplitHostPort(p.DebugAddr())
	require.NoError(t, err)
	require.Equal(t, "::1", host)
	require.Equal(t, "8090", port)
}

// The instance id is what makes a per-instance subscription per-instance, so two
// replicas must not share one; a deploy that names its replicas names them here.
func TestInstanceIdentityComesFromTheDeploy(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	t.Setenv("INSTANCE_ID", "replica-2")
	p, err := LoadPlatform("gateway")
	require.NoError(t, err)
	require.Equal(t, "replica-2", p.InstanceID)

	t.Setenv("INSTANCE_ID", "")
	p, err = LoadPlatform("gateway")
	require.NoError(t, err)
	host, err := os.Hostname()
	require.NoError(t, err)
	require.Equal(t, host, p.InstanceID, "otherwise the hostname, which is already unique in a compose project")
}

// The service name prefixes every metric name and appears in every log line, so it
// comes from main and not from the environment: a service that could rename itself
// would stop matching its own dashboards.
func TestTheServiceNameIsWhatMainPassed(t *testing.T) {
	isolate(t)
	t.Setenv("MQ_KIND", "kafka")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")
	t.Setenv("SERVICE", "trading")
	t.Setenv("SERVICE_NAME", "trading")

	p, err := LoadPlatform("risk")
	require.NoError(t, err)
	require.Equal(t, "risk", p.Service, "the environment cannot rename a service")
}
