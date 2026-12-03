package auth

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestParseToken_RequiresExpirationAndChecksIssuerAudience(t *testing.T) {
	secret := []byte("test-secret-key-at-least-32-bytes!!")
	cfg := &Config{
		Enabled:          true,
		JWTSecret:        secret,
		ExpectedIssuer:   "cronos-auth",
		ExpectedAudience: "cronos-api",
	}

	sign := func(claims Claims) string {
		t.Helper()
		tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(secret)
		if err != nil {
			t.Fatalf("sign token: %v", err)
		}
		return tok
	}

	// Missing exp must be rejected even when iss/aud match.
	noExp := sign(Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:  "alice",
			Issuer:   "cronos-auth",
			Audience: jwt.ClaimStrings{"cronos-api"},
		},
	})
	if _, err := ParseToken(noExp, cfg); err == nil {
		t.Fatal("expected token without exp claim to be rejected")
	}

	// Wrong issuer must be rejected.
	wrongIss := sign(Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "alice",
			Issuer:    "other-issuer",
			Audience:  jwt.ClaimStrings{"cronos-api"},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	if _, err := ParseToken(wrongIss, cfg); err == nil {
		t.Fatal("expected token with wrong issuer to be rejected")
	}

	// Wrong audience must be rejected.
	wrongAud := sign(Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "alice",
			Issuer:    "cronos-auth",
			Audience:  jwt.ClaimStrings{"other-service"},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	if _, err := ParseToken(wrongAud, cfg); err == nil {
		t.Fatal("expected token with wrong audience to be rejected")
	}

	// Valid exp + iss + aud must succeed.
	valid := sign(Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   "alice",
			Issuer:    "cronos-auth",
			Audience:  jwt.ClaimStrings{"cronos-api"},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	claims, err := ParseToken(valid, cfg)
	if err != nil {
		t.Fatalf("expected valid token to succeed, got %v", err)
	}
	if claims.Subject != "alice" {
		t.Fatalf("subject = %q, want alice", claims.Subject)
	}
}
