package service

import "testing"

func TestValidateUsername(t *testing.T) {
	valid := map[string]string{
		"alice":                            "alice",
		"ALICE":                            "alice", // normalized to lowercase
		"a_b":                              "a_b",
		"d.1":                              "d.1",
		"x-y":                              "x-y",
		"abc":                              "abc",
		"abcdefghijklmnopqrstuvwxyzabcdef": "abcdefghijklmnopqrstuvwxyzabcdef", // 32 chars
	}
	for in, want := range valid {
		got, err := validateUsername(in)
		if err != nil {
			t.Errorf("validateUsername(%q) = error %v, want %q", in, err, want)
			continue
		}
		if got != want {
			t.Errorf("validateUsername(%q) = %q, want %q", in, got, want)
		}
	}

	for _, in := range []string{"", "ab", "abcdefghijklmnopqrstuvwxyzabcdefghi", "a b", "a@b", "a/b", "a!b", "abé", "a b c"} {
		got, err := validateUsername(in)
		if err == nil {
			t.Errorf("validateUsername(%q) = %q, want an error", in, got)
		}
	}
}

func TestValidateUsernameErrorNamesField(t *testing.T) {
	_, err := validateUsername("a b")
	validation, ok := err.(*ValidationError)
	if !ok {
		t.Fatalf("want *ValidationError, got %T (%v)", err, err)
	}
	if validation.Field != "username" {
		t.Errorf("Field = %q, want username", validation.Field)
	}
}

func TestValidateEmail(t *testing.T) {
	for _, in := range []string{"a@b.co", "Alice@Example.com", "first.last+tag@sub.example.co.uk", "x@y.z"} {
		if _, err := validateEmail(in); err != nil {
			t.Errorf("validateEmail(%q) = %v, want accepted", in, err)
		}
	}

	// The stored form is kept as given; uniqueness is enforced elsewhere.
	got, err := validateEmail("Alice@Example.com")
	if err != nil {
		t.Fatalf("validateEmail: %v", err)
	}
	if got != "Alice@Example.com" {
		t.Errorf("validateEmail = %q, want the address as given", got)
	}

	for _, in := range []string{"", "nope", "@example.com", "alice@", "a@b", "a@@b.com", "a..b@example.com", "a@b.", "a@.com"} {
		if _, err := validateEmail(in); err == nil {
			t.Errorf("validateEmail(%q) accepted, want an error", in)
		}
	}

	// RFC 5321's practical limit is 254 characters, inclusive.
	if _, err := validateEmail(repeat('x', 248) + "@e.com"); err != nil { // 254 chars
		t.Errorf("254-char email rejected (%v), want accepted", err)
	}
	if _, err := validateEmail(repeat('x', 249) + "@e.com"); err == nil { // 255 chars
		t.Error("255-char email accepted, want rejected")
	}
}

func TestValidatePassword(t *testing.T) {
	if err := validatePassword("eightchar"); err != nil {
		t.Errorf("validatePassword(8 chars) = %v, want accepted", err)
	}
	if err := validatePassword(repeat('x', 72)); err != nil {
		t.Errorf("validatePassword(72 chars) = %v, want accepted", err)
	}
	for _, in := range []string{"", "sevench", repeat('x', 73), repeat('x', 5000)} {
		if err := validatePassword(in); err == nil {
			t.Errorf("validatePassword(len %d) accepted, want an error", len(in))
		}
	}
}

func repeat(b byte, n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return string(out)
}
