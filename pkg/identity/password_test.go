package identity

import (
	"strings"
	"testing"
)

// TestPasswordDigest checks that only a one-way digest is stored and that a
// wrong or malformed digest never verifies (C-63).
func TestPasswordDigest(t *testing.T) {
	password := "correct-horse-battery"
	digest, err := hashPassword(password)
	if err != nil {
		t.Fatalf("hash password: %v", err)
	}
	if strings.Contains(digest, password) {
		t.Fatalf("digest %q contains the password", digest)
	}
	if !verifyPassword(digest, password) {
		t.Fatal("the digest does not verify its password")
	}
	if verifyPassword(digest, password+"x") {
		t.Fatal("a different password verified")
	}
	other, err := hashPassword(password)
	if err != nil {
		t.Fatalf("hash password again: %v", err)
	}
	if other == digest {
		t.Fatal("two hashes of one password share a salt")
	}
	for _, malformed := range []string{"", "plain-text", "argon2id$v=19$m=1,t=1,p=1$bad$bad", digest[:len(digest)-2]} {
		if verifyPassword(malformed, password) {
			t.Fatalf("malformed digest %q verified", malformed)
		}
	}
}

// TestPasswordDigest__refuses_each_malformed_encoding checks the parser C-63's
// login path depends on (KOSD-TC-117 / KOSD-AC-58): a digest whose scheme, version, parameters or encoded
// halves are wrong never verifies, so a doctored row cannot become a credential.
func TestPasswordDigest__refuses_each_malformed_encoding(t *testing.T) {
	for _, encoded := range []string{
		"argon2id$v=99$m=19456,t=2,p=1$c2FsdA$a2V5",
		"argon2id$version$m=19456,t=2,p=1$c2FsdA$a2V5",
		"argon2id$v=19$m=19456,t=2$c2FsdA$a2V5",
		"argon2id$v=19$x=1,t=2,p=1$c2FsdA$a2V5",
		"argon2id$v=19$m=19456,x=2,p=1$c2FsdA$a2V5",
		"argon2id$v=19$m=19456,t=2,q=1$c2FsdA$a2V5",
		"argon2id$v=19$m=19456,t=2,p=1$!!!$a2V5",
		"argon2id$v=19$m=19456,t=2,p=1$c2FsdA$",
	} {
		if verifyPassword(encoded, "correct-horse-battery") {
			t.Fatalf("malformed digest %q verified", encoded)
		}
	}
}
