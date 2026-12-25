// Package auth issues and verifies the JWTs that identify every caller.
package auth

import (
	"context"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"tomatolive/internal/domain"
)

type Tokens struct {
	secret []byte
	ttl    time.Duration
}

func NewTokens(secret string, ttl time.Duration) *Tokens {
	return &Tokens{secret: []byte(secret), ttl: ttl}
}

type claims struct {
	Role domain.Role `json:"role"`
	jwt.RegisteredClaims
}

const issuer = "tomato-live"

func (t *Tokens) Issue(a domain.Actor) (string, error) { return t.IssueFor(a, t.ttl) }

func (t *Tokens) IssueFor(a domain.Actor, ttl time.Duration) (string, error) {
	now := time.Now()
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims{a.Role, jwt.RegisteredClaims{
		Issuer: issuer, Subject: a.ID.String(),
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}}).SignedString(t.secret)
}

// Verify pins the algorithm (no "none"/RS256 confusion) and requires an expiry.
func (t *Tokens) Verify(raw string) (domain.Actor, time.Time, error) {
	var c claims
	_, err := jwt.ParseWithClaims(raw, &c, func(*jwt.Token) (any, error) { return t.secret, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(issuer), jwt.WithExpirationRequired())
	if err != nil {
		return domain.Actor{}, time.Time{}, err
	}
	id, err := uuid.Parse(c.Subject)
	if err != nil {
		return domain.Actor{}, time.Time{}, err
	}
	return domain.Actor{ID: id, Role: c.Role}, c.ExpiresAt.Time, nil
}

type ctxKey struct{}

func WithActor(ctx context.Context, a domain.Actor) context.Context {
	return context.WithValue(ctx, ctxKey{}, a)
}

func ActorFrom(ctx context.Context) domain.Actor {
	a, _ := ctx.Value(ctxKey{}).(domain.Actor)
	return a
}
