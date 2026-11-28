package env

import (
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// Every name here is prefixed so a test cannot read a setting the surrounding
// process happens to have, and so an unset name really is unset.
const (
	testString = "FXTS_TEST_STRING"
	testCSV    = "FXTS_TEST_CSV"
	testInt    = "FXTS_TEST_INT"
	testBool   = "FXTS_TEST_BOOL"
	testDur    = "FXTS_TEST_DURATION"
	testDec    = "FXTS_TEST_DECIMAL"
)

// An environment that says "" is an environment that says nothing: compose passes an
// unset variable through as empty, and a service that reads that as a setting has a
// topic named "".
func TestStringDefaultsUnsetAndEmptyAlike(t *testing.T) {
	require.Equal(t, "fx.orders", String(testString, "fx.orders"), "unset is the default")

	t.Setenv(testString, "")
	require.Equal(t, "fx.orders", String(testString, "fx.orders"), "empty is the same as unset")

	t.Setenv(testString, "fx.trades")
	require.Equal(t, "fx.trades", String(testString, "fx.orders"), "a set value wins over the default")
}

// A setting the process cannot run without is an error that names the variable: the
// person reading it has to go set it, not go read the code.
func TestRequiredNamesTheVariableItWants(t *testing.T) {
	_, err := Required(testString)
	require.Error(t, err)
	require.ErrorContains(t, err, testString)
	require.NotContains(t, err.Error(), "fx.orders", "there is no value to quote back")

	for _, blank := range []string{"", "   ", "\t"} {
		t.Setenv(testString, blank)
		_, err := Required(testString)
		require.Error(t, err, "a name that is only whitespace is not a name, %q", blank)
	}

	t.Setenv(testString, "  fx.orders  ")
	got, err := Required(testString)
	require.NoError(t, err)
	require.Equal(t, "fx.orders", got, "and a value is trimmed, because a newline from a .env file is not part of a topic name")
}

func TestCSVReadsAListOfEndpoints(t *testing.T) {
	got, err := CSV(testCSV)
	require.NoError(t, err)
	require.Nil(t, got, "an unset list is an empty list, and the caller decides whether it can run with that")

	t.Setenv(testCSV, "kafka:9092")
	got, err = CSV(testCSV)
	require.NoError(t, err)
	require.Equal(t, []string{"kafka:9092"}, got)

	t.Setenv(testCSV, " kafka:9092 , kafka:9093 ")
	got, err = CSV(testCSV)
	require.NoError(t, err)
	require.Equal(t, []string{"kafka:9092", "kafka:9093"}, got,
		"spaces around entries are formatting, and a broker name with a space in it is not a broker")

	t.Setenv(testCSV, "kafka:9092,,kafka:9093")
	_, err = CSV(testCSV)
	require.ErrorContains(t, err, testCSV)
	require.ErrorContains(t, err, "empty entry")

	t.Setenv(testCSV, ",")
	_, err = CSV(testCSV)
	require.Error(t, err, "a lone comma is an empty list written wrong, not an empty list")
}

// Defaulting a typo is how a ceiling ends up being one, so a value that is present
// and wrong is always an error.
func TestIntReadsAPositiveCount(t *testing.T) {
	got, err := Int(testInt, 25)
	require.NoError(t, err)
	require.Equal(t, 25, got)

	for _, v := range []string{"1", "7", "1000000"} {
		t.Setenv(testInt, v)
		got, err = Int(testInt, 25)
		require.NoError(t, err, v)
		require.Equal(t, v, strconv.Itoa(got), v)
	}

	for _, v := range []string{"0", "-1", "1.5", "ten", "", " "} {
		t.Setenv(testInt, v)
		if v == "" {
			got, err = Int(testInt, 25)
			require.NoError(t, err, "empty is unset, which is the default")
			require.Equal(t, 25, got)
			continue
		}
		_, err = Int(testInt, 25)
		require.ErrorContains(t, err, testInt, v)
		require.ErrorContains(t, err, v, "the refusal quotes what was set, because that is the typo")
	}

	t.Setenv(testInt, "0")
	_, err = Int(testInt, 25)
	require.Error(t, err, "zero is not a ceiling for anything these services read this way")
}

func TestIntAtLeastUsesTheCallersFloor(t *testing.T) {
	got, err := IntAtLeast(testInt, 5, 1)
	require.NoError(t, err)
	require.Equal(t, 5, got, "a default above the floor is used as given")

	t.Setenv(testInt, "1")
	got, err = IntAtLeast(testInt, 5, 1)
	require.NoError(t, err)
	require.Equal(t, 1, got, "the floor is inclusive: it is the smallest value the caller can apply")

	t.Setenv(testInt, "0")
	_, err = IntAtLeast(testInt, 5, 1)
	require.ErrorContains(t, err, "at least 1")

	t.Setenv(testInt, "nope")
	_, err = IntAtLeast(testInt, 5, 1)
	require.ErrorContains(t, err, "integer")

	// A caller whose own fallback breaks its own rule is a wiring mistake, and it
	// should stop the process rather than run with a value it said was impossible.
	t.Setenv(testInt, "")
	_, err = IntAtLeast(testInt, 0, 1)
	require.ErrorContains(t, err, "default 0")
	require.ErrorContains(t, err, "minimum 1")
}

func TestNonNegativeIntIsHowOffIsSpelled(t *testing.T) {
	got, err := NonNegativeInt(testInt, 100)
	require.NoError(t, err)
	require.Equal(t, 100, got)

	t.Setenv(testInt, "0")
	got, err = NonNegativeInt(testInt, 100)
	require.NoError(t, err)
	require.Equal(t, 0, got, "0 means off, which is a value and not a mistake")

	for _, v := range []string{"-1", "0.5", "off"} {
		t.Setenv(testInt, v)
		_, err = NonNegativeInt(testInt, 100)
		require.Error(t, err, v)
	}
}

func TestBoolAcceptsTheWordsPeopleWrite(t *testing.T) {
	for _, v := range []string{"true", "TRUE", "True", "1", "yes", "YES", "on", " true "} {
		t.Setenv(testBool, v)
		got, err := Bool(testBool, false)
		require.NoError(t, err, v)
		require.True(t, got, v)
	}

	for _, v := range []string{"false", "FALSE", "0", "no", "off", " No "} {
		t.Setenv(testBool, v)
		got, err := Bool(testBool, true)
		require.NoError(t, err, v)
		require.False(t, got, v)
	}

	// A setting that quietly defaults to false when mistyped is a setting nobody
	// notices they mistyped.
	for _, v := range []string{"maybe", "2", "nope", "t", "enable"} {
		t.Setenv(testBool, v)
		_, err := Bool(testBool, true)
		require.ErrorContains(t, err, testBool, v)
		require.ErrorContains(t, err, v, "and it quotes the value back")
	}

	t.Setenv(testBool, "")
	got, err := Bool(testBool, true)
	require.NoError(t, err)
	require.True(t, got, "empty is unset")
}

// A silently ignored interval is how a flush window ends up never firing, so a
// misparsed duration is fatal.
func TestDurationIsParsedOrFatal(t *testing.T) {
	got, err := Duration(testDur, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, got)

	t.Setenv(testDur, "1500ms")
	got, err = Duration(testDur, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1500*time.Millisecond, got)

	t.Setenv(testDur, "1m30s")
	got, err = Duration(testDur, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 90*time.Second, got)

	for _, v := range []string{"5", "5s ago", "PT5M", "-1s", "0", "0s"} {
		t.Setenv(testDur, v)
		_, err = Duration(testDur, 5*time.Second)
		if v == "0" || v == "0s" {
			require.ErrorContains(t, err, "positive duration", v)
			continue
		}
		require.ErrorContains(t, err, "5ms", "%s: the refusal gives the shape that parses", v)
		require.ErrorContains(t, err, v, "%s and quotes what did not", v)
	}

	t.Setenv(testDur, "")
	got, err = Duration(testDur, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 5*time.Second, got, "empty is unset")
}

func TestNonNegativeDurationIsWhereZeroMeansOff(t *testing.T) {
	got, err := NonNegativeDuration(testDur, time.Minute)
	require.NoError(t, err)
	require.Equal(t, time.Minute, got)

	t.Setenv(testDur, "0")
	got, err = NonNegativeDuration(testDur, time.Minute)
	require.NoError(t, err)
	require.Zero(t, got, "a zero window is a caller turning the thing off, not a typo")

	t.Setenv(testDur, "-1ms")
	_, err = NonNegativeDuration(testDur, time.Minute)
	require.Error(t, err, "negative is not off, it is nonsense")
}

// A level that decides a stop-out is not something to read through a float, and a
// level nobody can parse must not become the default level.
func TestDecimalReadsTheContractsOwnMoney(t *testing.T) {
	got, err := Decimal(testDec, decimal.RequireFromString("0.5"))
	require.NoError(t, err)
	require.Equal(t, "0.5", got.String())

	t.Setenv(testDec, "0.75")
	got, err = Decimal(testDec, decimal.RequireFromString("0.5"))
	require.NoError(t, err)
	require.Equal(t, "0.75", got.String())
	require.False(t, got.Equal(decimal.RequireFromString("0.5")))

	t.Setenv(testDec, "0.0000000001")
	got, err = Decimal(testDec, decimal.Zero)
	require.NoError(t, err)
	require.Equal(t, int32(-10), got.Exponent(), "the whole scale the column holds")

	t.Setenv(testDec, "  1.25  ")
	got, err = Decimal(testDec, decimal.Zero)
	require.NoError(t, err)
	require.Equal(t, "1.25", got.String())

	for _, v := range []string{"abc", "1.2.3", "NaN", "Infinity", "1e999999", "50%"} {
		t.Setenv(testDec, v)
		_, err = Decimal(testDec, decimal.RequireFromString("0.5"))
		require.ErrorContains(t, err, testDec, v)
		require.ErrorContains(t, err, v, "and the bad value is what it says", v)
	}

	t.Setenv(testDec, "")
	got, err = Decimal(testDec, decimal.RequireFromString("0.5"))
	require.NoError(t, err)
	require.Equal(t, "0.5", got.String())
}

// The instance id is what makes a per-instance subscription per-instance, so two
// replicas must not share one.
func TestInstanceIDIsUniqueWithinADeploy(t *testing.T) {
	t.Setenv("INSTANCE_ID", "replica-2")
	require.Equal(t, "replica-2", InstanceID(), "a deploy that names its replicas names them here")

	t.Setenv("INSTANCE_ID", "")
	host, err := os.Hostname()
	require.NoError(t, err)
	require.Equal(t, host, InstanceID(), "otherwise the hostname, which is already unique in a compose project")

	t.Setenv("INSTANCE_ID", " ")
	require.Equal(t, " ", InstanceID(),
		"a value that is set is respected even when it looks wrong, because naming is the operator's call")
}
