package jwtx

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"
)

func TestIssueVerify(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	s := NewSigner(priv, 10*time.Minute)
	tok, _, err := s.Issue(42, []string{"admin"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewStaticVerifier(pub).Verify(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if c.UserID != 42 || !c.HasRole("admin") {
		t.Fatalf("claims = %+v", c)
	}
}

func TestVerifyRejects(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	otherPub, _, _ := ed25519.GenerateKey(rand.Reader)
	s := NewSigner(priv, time.Minute)

	tok, _, _ := s.Issue(1, nil, time.Now())
	if _, err := NewStaticVerifier(otherPub).Verify(context.Background(), tok); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong key: err = %v", err)
	}
	old, _, _ := s.Issue(1, nil, time.Now().Add(-time.Hour))
	if _, err := NewStaticVerifier(priv.Public().(ed25519.PublicKey)).Verify(context.Background(), old); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expired: err = %v", err)
	}
}
