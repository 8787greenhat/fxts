// Package env reads process settings from the environment, which is the only
// configuration this family's services take: no config file, no flags, and a
// container that starts with nothing but its image and its environment.
//
// The rule throughout is that a value with a fallback is defaulted and a value the
// process cannot run without is a hard error, and that a value that is *present and
// wrong* is always an error. Defaulting a typo is how a flush window ends up never
// firing and how a ceiling ends up being one.
package env

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// String returns the value of name, or fallback when it is unset or empty. An
// environment that says "" is an environment that says nothing: compose passes an
// unset variable through as empty, and a service must not read that as a setting.
func String(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// Required returns a setting the process cannot run without. The error names the
// variable rather than the value, because the person reading it has to go set it.
func Required(name string) (string, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return "", fmt.Errorf("%s is not set", name)
	}
	return v, nil
}

// CSV reads a comma-separated list, trimming the spaces around each entry. An
// unset name is an empty list rather than an error — it is the caller that decides
// whether an empty list is something it can run with. "a,,b" is an error: an empty
// entry is a typo in a list of endpoints, and a service that connected to a broker
// named "" would be a service nobody configured.
func CSV(name string) ([]string, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return nil, nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, fmt.Errorf("%s has an empty entry", name)
		}
		out = append(out, p)
	}
	return out, nil
}

// Int reads a positive integer, or fallback when unset. Zero is not a valid
// ceiling for anything these services use, so it is refused rather than defaulted.
func Int(name string, fallback int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", name, v)
	}
	return n, nil
}

// IntAtLeast reads an integer that must be at least min. A count of 0 messages is
// meaningful for some ceilings and nonsense for others, and only the caller knows
// which one it is reading. The default is checked against the floor too: a caller
// whose own fallback breaks its own rule is a wiring mistake, and it should stop the
// process rather than run with a value the caller said it could not have.
func IntAtLeast(name string, fallback, min int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		if fallback < min {
			return 0, fmt.Errorf("%s is unset, and its default %d is below the minimum %d", name, fallback, min)
		}
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer, got %q", name, v)
	}
	if n < min {
		return 0, fmt.Errorf("%s must be at least %d, got %d", name, min, n)
	}
	return n, nil
}

// NonNegativeInt reads an integer that may be zero, for the settings where 0 means
// "off".
func NonNegativeInt(name string, fallback int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be zero or a positive integer, got %q", name, v)
	}
	return n, nil
}

// Bool reads true, false, 1, 0, yes, no or on, off, case-insensitively. Anything
// else is an error: a setting that "defaults to false when mistyped" is a setting
// nobody notices they mistyped.
func Bool(name string, fallback bool) (bool, error) {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	if v == "" {
		return fallback, nil
	}
	switch v {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be true or false, got %q", name, v)
	}
}

// Duration reads a Go duration such as "5ms". A typo is fatal rather than
// defaulted: a silently ignored interval is how a sync loop ends up never running.
// A negative duration is refused; use NonNegativeDuration when 0 means off.
func Duration(name string, fallback time.Duration) (time.Duration, error) {
	return duration(name, fallback, false)
}

// NonNegativeDuration reads a duration that may be zero, where zero means the
// thing it bounds is off.
func NonNegativeDuration(name string, fallback time.Duration) (time.Duration, error) {
	return duration(name, fallback, true)
}

func duration(name string, fallback time.Duration, allowZero bool) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration such as 5ms, got %q", name, v)
	}
	if d < 0 || (d == 0 && !allowZero) {
		want := "a positive duration"
		if allowZero {
			want = "a duration of zero or more"
		}
		return 0, fmt.Errorf("%s must be %s such as 5ms, got %q", name, want, v)
	}
	return d, nil
}

// Decimal reads an exact decimal such as a stop-out level, or fallback when unset.
// The value is the contract's own Money type: a level that decides a stop-out is
// not something to read through a float.
func Decimal(name string, fallback wire.Money) (wire.Money, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback, nil
	}
	d, err := wire.ParseJSON([]byte(`"` + v + `"`))
	if err != nil {
		return wire.Zero, fmt.Errorf("%s must be a decimal number, got %q", name, v)
	}
	return d, nil
}

// InstanceID identifies this process, which is what makes a per-instance
// subscription per-instance: the quotes subscription is named after the instance,
// so every instance receives every price rather than one of them receiving any.
//
// INSTANCE_ID wins when set — a deploy that names its replicas names them here —
// and the hostname is the fallback, because that is already unique within a compose
// project or a Kubernetes namespace. With neither, "0".
func InstanceID() string {
	if v := os.Getenv("INSTANCE_ID"); v != "" {
		return v
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "0"
}
