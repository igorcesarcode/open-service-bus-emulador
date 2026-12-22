package amqpsb

import (
	"context"
	"crypto/subtle"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
)

// claimsKey is where a connection keeps its claims in amqp.ConnData.
type claimsKey struct{}

// connClaims holds the claims a connection has presented, by the audience
// of the put-token request that carried them. A new token for an audience
// replaces the old one.
type connClaims struct {
	mu     sync.Mutex
	claims map[string]*auth.Claims
}

func (c *connClaims) put(audience string, cl *auth.Claims) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.claims == nil {
		c.claims = map[string]*auth.Claims{}
	}
	c.claims[audience] = cl
}

func (c *connClaims) allows(path string, right auth.Right, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.claims {
		if cl.Allows(path, right, now) {
			return true
		}
	}
	return false
}

func (c *connClaims) allowsAny(path string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.claims {
		if cl.AllowsAny(path, now) {
			return true
		}
	}
	return false
}

func (h *Handler) claimsOf(ctx context.Context) *connClaims {
	data := amqp.ConnData(ctx)
	if data == nil {
		return &connClaims{}
	}
	v, _ := data.LoadOrStore(claimsKey{}, &connClaims{})
	return v.(*connClaims)
}

// saslGrant scopes a SASL PLAIN authentication result to the exact Authority
// that verified it, preventing credentials from leaking across namespaces.
type saslGrant struct {
	authority *auth.Authority
	claims    *auth.Claims
}

// saslClaims extracts any claims authenticated during SASL PLAIN negotiation
// for h's authority.
func (h *Handler) saslClaims(ctx context.Context) *auth.Claims {
	switch v := amqp.SASLIdentity(ctx).(type) {
	case saslGrant:
		if v.authority == h.Auth {
			return v.claims
		}
	case map[*auth.Authority]*auth.Claims:
		return v[h.Auth]
	case *auth.Claims:
		return v
	}
	return nil
}

// AuthenticatePlain validates SASL PLAIN credentials (policy keyName + SAS key
// or SharedAccessSignature token) against the given authorities. When
// authentication is disabled on every authority, it accepts any credentials
// and returns (nil, nil). On multi-namespace servers where some namespaces have
// authentication disabled and others have it enabled, valid credentials on
// auth-enabled namespaces are preserved in the per-authority grant map while
// non-matching credentials still succeed at SASL with empty grants so
// unauthenticated namespaces remain reachable (and auth-enabled namespaces
// still deny access on attach unless a CBS token is presented).
func AuthenticatePlain(ctx context.Context, authorities []*auth.Authority, authcid, password string) (any, error) {
	var anyEnabled, anyDisabled bool
	for _, a := range authorities {
		if a != nil && a.Enabled() {
			anyEnabled = true
		} else {
			anyDisabled = true
		}
	}
	if !anyEnabled {
		return nil, nil
	}
	if len(authorities) == 1 {
		cl, err := authenticatePlainAuthority(ctx, authorities[0], authcid, password)
		if err != nil {
			return nil, err
		}
		return saslGrant{authority: authorities[0], claims: cl}, nil
	}
	matched := make(map[*auth.Authority]*auth.Claims)
	var lastErr error
	for _, a := range authorities {
		if a == nil || !a.Enabled() {
			continue
		}
		cl, err := authenticatePlainAuthority(ctx, a, authcid, password)
		if err != nil {
			lastErr = err
			continue
		}
		matched[a] = cl
	}
	if len(matched) == 0 {
		if anyDisabled {
			return matched, nil
		}
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, auth.ErrUnauthorized
	}
	return matched, nil
}

func authenticatePlainAuthority(ctx context.Context, a *auth.Authority, authcid, password string) (*auth.Claims, error) {
	if !a.LocalAuthEnabled() {
		return nil, auth.ErrLocalAuthOff
	}
	if trimmed := strings.TrimSpace(password); len(trimmed) >= len("SharedAccessSignature ") &&
		strings.EqualFold(trimmed[:len("SharedAccessSignature ")], "SharedAccessSignature ") {
		cl, err := a.Authenticate(ctx, "", "", trimmed)
		if err != nil {
			return nil, err
		}
		return cl, nil
	}
	if authcid == "" || password == "" {
		return nil, auth.ErrUnauthorized
	}
	var grants []auth.Grant
	for _, p := range a.Policies("", true) {
		if p.Name != authcid {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(password), []byte(p.PrimaryKey)) == 1 ||
			subtle.ConstantTimeCompare([]byte(password), []byte(p.SecondaryKey)) == 1 {
			grants = append(grants, auth.Grant{Scope: p.Scope, Rights: p.Rights})
		}
	}
	if len(grants) == 0 {
		return nil, auth.ErrUnauthorized
	}
	return &auth.Claims{
		Grants:    grants,
		Principal: authcid,
		Source:    "sasl-plain",
	}, nil
}

// authorized reports whether the connection may use right on the entity at
// path. Without authentication everything is allowed.
func (h *Handler) authorized(ctx context.Context, path string, right auth.Right) bool {
	if !h.Auth.Enabled() {
		return true
	}
	now := time.Now()
	if cl := h.saslClaims(ctx); cl != nil && cl.Allows(path, right, now) {
		return true
	}
	return h.claimsOf(ctx).allows(path, right, now)
}

func (h *Handler) authorizedAny(ctx context.Context, path string) bool {
	if !h.Auth.Enabled() {
		return true
	}
	now := time.Now()
	if cl := h.saslClaims(ctx); cl != nil && cl.AllowsAny(path, now) {
		return true
	}
	return h.claimsOf(ctx).allowsAny(path, now)
}

// unauthorized is the error Service Bus answers when a link needs a claim
// the connection does not have.
func unauthorized(resource, claims string) error {
	return amqp.NewError(amqp.CondUnauthorizedAccess, fmt.Sprintf(
		"Unauthorized access. '%s' claim(s) are required to perform this operation. Resource: '%s'.", claims, resource))
}

// managementRight is the right a $management operation needs: sending and
// scheduling need Send, rule operations need Manage, and the rest, which
// work on received messages and sessions, need Listen.
func managementRight(op string) auth.Right {
	switch strings.TrimPrefix(op, "com.microsoft:") {
	case "schedule-message", "cancel-scheduled-message":
		return auth.Send
	case "add-rule", "remove-rule", "enumerate-rules":
		return auth.Manage
	}
	return auth.Listen
}
