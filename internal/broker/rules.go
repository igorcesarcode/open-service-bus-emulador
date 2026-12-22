package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// DefaultRuleName is the rule every new subscription starts with.
const DefaultRuleName = "$Default"

// ErrRuleNotFound reports an unknown rule.
var ErrRuleNotFound = errors.New("broker: rule not found")

// FilterKind is the type of a rule filter.
type FilterKind string

const (
	FilterSQL         FilterKind = "Sql"
	FilterCorrelation FilterKind = "Correlation"
	FilterTrue        FilterKind = "True"
	FilterFalse       FilterKind = "False"
)

// RuleFilter selects the messages a rule copies into its subscription.
type RuleFilter struct {
	Kind        FilterKind                `json:"kind"`
	SQL         string                    `json:"sql,omitempty"`
	Correlation *filter.CorrelationFilter `json:"correlation,omitempty"`
	// Parameters are the values of @name references in SQL.
	Parameters filter.Values `json:"parameters,omitempty"`
}

// Rule is a subscription rule: a filter and an optional SQL action.
type Rule struct {
	Name   string     `json:"-"`
	Filter RuleFilter `json:"filter"`
	// Action is a SQL rule action; empty means none.
	Action           string        `json:"action,omitempty"`
	ActionParameters filter.Values `json:"actionParameters,omitempty"`
	CreatedAt        time.Time     `json:"-"`
}

// TrueRule returns a rule that selects every message.
func TrueRule(name string) Rule {
	return Rule{Name: name, Filter: RuleFilter{Kind: FilterTrue}}
}

// compiledRule is a validated rule ready for evaluation.
type compiledRule struct {
	Rule
	id     int64
	sql    *filter.SQLFilter
	corr   *filter.CompiledCorrelationFilter
	action *filter.SQLAction
}

// validateRuleName checks a rule name. Unlike entity names, rule names may
// start with $, as $Default does.
func validateRuleName(name string) error {
	switch {
	case name == "":
		return fmt.Errorf("%w: empty rule name", ErrInvalidOperation)
	case len(name) > 50:
		return fmt.Errorf("%w: rule name %q is longer than 50 characters", ErrInvalidOperation, name)
	case strings.ContainsAny(name, "/\\?#"):
		return fmt.Errorf("%w: invalid character in rule name %q", ErrInvalidOperation, name)
	}
	return nil
}

func compileRule(r Rule) (*compiledRule, error) {
	if err := validateRuleName(r.Name); err != nil {
		return nil, err
	}
	c := &compiledRule{Rule: r}
	var err error
	switch r.Filter.Kind {
	case FilterTrue, FilterFalse:
	case FilterSQL:
		if c.sql, err = filter.ParseSQLFilter(r.Filter.SQL); err != nil {
			return nil, fmt.Errorf("%w: rule %s: %v", ErrInvalidOperation, r.Name, err)
		}
		c.sql = c.sql.WithParameters(r.Filter.Parameters)
	case FilterCorrelation:
		if r.Filter.Correlation == nil {
			c.Filter.Correlation = &filter.CorrelationFilter{}
		}
		c.corr = c.Filter.Correlation.Compile()
	default:
		return nil, fmt.Errorf("%w: rule %s: unknown filter type %q", ErrInvalidOperation, r.Name, r.Filter.Kind)
	}
	if strings.TrimSpace(r.Action) != "" {
		if c.action, err = filter.ParseSQLAction(r.Action); err != nil {
			return nil, fmt.Errorf("%w: rule %s: %v", ErrInvalidOperation, r.Name, err)
		}
		c.action = c.action.WithParameters(r.ActionParameters)
	}
	return c, nil
}

// matchesAll reports whether the rule copies every message unchanged.
func (c *compiledRule) matchesAll() bool {
	if c.action != nil {
		return false
	}
	if c.Filter.Kind == FilterTrue {
		return true
	}
	return c.Filter.Kind == FilterCorrelation && c.corr.MatchAll()
}

func (c *compiledRule) match(m filter.Message) (bool, error) {
	switch c.Filter.Kind {
	case FilterTrue:
		return true, nil
	case FilterFalse:
		return false, nil
	case FilterCorrelation:
		return c.corr.Match(m), nil
	}
	return c.sql.Match(m)
}

func (c *compiledRule) row(subscriptionID int64) (*store.Rule, error) {
	props, err := json.Marshal(c.Rule)
	if err != nil {
		return nil, err
	}
	return &store.Rule{ID: c.id, SubscriptionID: subscriptionID, Name: c.Name, Props: props, CreatedAt: c.CreatedAt.UnixMilli()}, nil
}

func ruleFromRow(r *store.Rule) (*compiledRule, error) {
	var rule Rule
	if err := json.Unmarshal(r.Props, &rule); err != nil {
		return nil, fmt.Errorf("broker: rule %s: decoding: %w", r.Name, err)
	}
	rule.Name = r.Name
	rule.CreatedAt = time.UnixMilli(r.CreatedAt).UTC()
	c, err := compileRule(rule)
	if err != nil {
		return nil, err
	}
	c.id = r.ID
	return c, nil
}

func (b *Broker) subscription(path string) (*Entity, error) {
	rt := b.routes.Load()
	var e *Entity
	if rt != nil {
		e = rt.byPath[NormalizePath(path)]
	}
	if e == nil || e.Kind != KindSubscription {
		return nil, fmt.Errorf("%w: subscription %s", ErrEntityNotFound, path)
	}
	return e, nil
}

// Rules returns the rules of the subscription at path, in creation order.
func (b *Broker) Rules(path string) ([]Rule, error) {
	e, err := b.subscription(path)
	if err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []Rule
	for _, r := range b.rules[e.id] {
		out = append(out, r.Rule)
	}
	return out, nil
}

// AddRule adds a rule to the subscription at path. It returns
// ErrEntityExists if a rule of that name exists.
func (b *Broker) AddRule(ctx context.Context, path string, r Rule) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.add_rule", telemetry.Entity(path))
		defer done(&err)
	}
	if err := b.checkWritable(ctx); err != nil {
		return err
	}
	if err := b.checkLocks(ctx, opWrite, path); err != nil {
		return err
	}
	err = b.addRule(ctx, path, r)
	b.audit(ctx, "CreateRule", ruleEntity(path, r.Name), err, "")
	return err
}

func (b *Broker) addRule(ctx context.Context, path string, r Rule) error {
	c, err := compileRule(r)
	if err != nil {
		return err
	}
	b.adminMu.Lock()
	defer b.adminMu.Unlock()
	e, err := b.subscription(path)
	if err != nil {
		return err
	}
	b.mu.RLock()
	existing := b.rules[e.id]
	b.mu.RUnlock()
	for _, x := range existing {
		if strings.EqualFold(x.Name, c.Name) {
			return fmt.Errorf("%w: rule %s on %s", ErrEntityExists, c.Name, e.DisplayPath())
		}
	}
	now := b.now().UTC().Truncate(time.Millisecond)
	nowMs := now.UnixMilli()
	c.CreatedAt = now
	row, err := c.row(e.id)
	if err != nil {
		return err
	}
	if err := b.store.Write(ctx, func(tx *store.Tx) error {
		if err := tx.InsertRule(row); err != nil {
			return err
		}
		return touchTx(tx, e, nowMs)
	}); err != nil {
		return err
	}
	c.id = row.ID
	b.touch(e, nowMs)
	b.mu.Lock()
	b.rules[e.id] = append(append([]*compiledRule(nil), existing...), c)
	b.publishLocked()
	b.mu.Unlock()
	return nil
}

// UpdateRule replaces the filter and action of an existing rule of the
// subscription at path, keeping its position and creation time.
func (b *Broker) UpdateRule(ctx context.Context, path string, r Rule) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.update_rule", telemetry.Entity(path))
		defer done(&err)
	}
	if err := b.checkWritable(ctx); err != nil {
		return err
	}
	if err := b.checkLocks(ctx, opWrite, path); err != nil {
		return err
	}
	err = b.updateRule(ctx, path, r)
	b.audit(ctx, "UpdateRule", ruleEntity(path, r.Name), err, "")
	return err
}

func (b *Broker) updateRule(ctx context.Context, path string, r Rule) error {
	c, err := compileRule(r)
	if err != nil {
		return err
	}
	b.adminMu.Lock()
	defer b.adminMu.Unlock()
	e, err := b.subscription(path)
	if err != nil {
		return err
	}
	b.mu.RLock()
	existing := b.rules[e.id]
	b.mu.RUnlock()
	for i, x := range existing {
		if !strings.EqualFold(x.Name, c.Name) {
			continue
		}
		c.id, c.Name, c.CreatedAt = x.id, x.Name, x.CreatedAt
		row, err := c.row(e.id)
		if err != nil {
			return err
		}
		nowMs := b.nowMillis()
		if err := b.store.Write(ctx, func(tx *store.Tx) error {
			if err := tx.UpdateRule(row); err != nil {
				return err
			}
			return touchTx(tx, e, nowMs)
		}); err != nil {
			return err
		}
		b.touch(e, nowMs)
		rules := append([]*compiledRule(nil), existing...)
		rules[i] = c
		b.mu.Lock()
		b.rules[e.id] = rules
		b.publishLocked()
		b.mu.Unlock()
		return nil
	}
	return fmt.Errorf("%w: The messaging entity '%s/Rules/%s' could not be found.", ErrRuleNotFound, e.DisplayPath(), r.Name)
}

// DeleteRule removes a rule from the subscription at path.
func (b *Broker) DeleteRule(ctx context.Context, path, name string) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.delete_rule")
		defer done(&err)
	}
	if err := b.checkWritable(ctx); err != nil {
		return err
	}
	if err := b.checkLocks(ctx, opWrite, path); err != nil {
		return err
	}
	err = b.deleteRule(ctx, path, name)
	b.audit(ctx, "DeleteRule", ruleEntity(path, name), err, "")
	return err
}

func (b *Broker) deleteRule(ctx context.Context, path, name string) error {
	b.adminMu.Lock()
	defer b.adminMu.Unlock()
	e, err := b.subscription(path)
	if err != nil {
		return err
	}
	b.mu.RLock()
	existing := b.rules[e.id]
	b.mu.RUnlock()
	for i, x := range existing {
		if !strings.EqualFold(x.Name, name) {
			continue
		}
		nowMs := b.nowMillis()
		if err := b.store.Write(ctx, func(tx *store.Tx) error {
			if err := tx.DeleteRule(x.id); err != nil {
				return err
			}
			return touchTx(tx, e, nowMs)
		}); err != nil {
			return err
		}
		b.touch(e, nowMs)
		rest := append(append([]*compiledRule(nil), existing[:i]...), existing[i+1:]...)
		b.mu.Lock()
		b.rules[e.id] = rest
		b.publishLocked()
		b.mu.Unlock()
		return nil
	}
	// Clients recognize a missing entity by Service Bus's wording.
	return fmt.Errorf("%w: The messaging entity '%s/Rules/%s' could not be found.", ErrRuleNotFound, e.DisplayPath(), name)
}

// SetRules replaces every rule of the subscription at path.
func (b *Broker) SetRules(ctx context.Context, path string, rules []Rule) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.set_rules", telemetry.Entity(path))
		defer done(&err)
	}
	if err := b.checkWritable(ctx); err != nil {
		return err
	}
	if err := b.checkLocks(ctx, opWrite, path); err != nil {
		return err
	}
	changed, err := b.setRules(ctx, path, rules)
	if changed || err != nil {
		b.audit(ctx, "SetRules", path, err, "")
	}
	return err
}

// setRules reports whether it changed anything: replacing the rules with the
// same ones is a no-op.
func (b *Broker) setRules(ctx context.Context, path string, rules []Rule) (bool, error) {
	compiled := make([]*compiledRule, len(rules))
	seen := map[string]bool{}
	now := b.now().UTC().Truncate(time.Millisecond)
	for i, r := range rules {
		c, err := compileRule(r)
		if err != nil {
			return false, err
		}
		if seen[strings.ToLower(c.Name)] {
			return false, fmt.Errorf("%w: duplicate rule %s", ErrInvalidOperation, c.Name)
		}
		seen[strings.ToLower(c.Name)] = true
		c.CreatedAt = now
		compiled[i] = c
	}
	b.adminMu.Lock()
	defer b.adminMu.Unlock()
	e, err := b.subscription(path)
	if err != nil {
		return false, err
	}
	b.mu.RLock()
	existing := b.rules[e.id]
	b.mu.RUnlock()
	if sameCompiledRules(existing, compiled) {
		return false, nil
	}
	nowMs := now.UnixMilli()
	err = b.store.Write(ctx, func(tx *store.Tx) error {
		for _, x := range existing {
			if err := tx.DeleteRule(x.id); err != nil {
				return err
			}
		}
		for _, c := range compiled {
			row, err := c.row(e.id)
			if err != nil {
				return err
			}
			row.ID = 0
			if err := tx.InsertRule(row); err != nil {
				return err
			}
			c.id = row.ID
		}
		return touchTx(tx, e, nowMs)
	})
	if err != nil {
		return false, err
	}
	b.touch(e, nowMs)
	b.mu.Lock()
	b.rules[e.id] = compiled
	b.publishLocked()
	b.mu.Unlock()
	return true, nil
}

// SameRules reports whether a and b hold the same rules in the same order,
// ignoring when they were created.
func SameRules(a, b []Rule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		x.CreatedAt, y.CreatedAt = time.Time{}, time.Time{}
		if !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}

func sameCompiledRules(a, b []*compiledRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i].Rule, b[i].Rule
		x.CreatedAt, y.CreatedAt = time.Time{}, time.Time{}
		if !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}

// Message annotations read or stamped by the broker.
const (
	annPartitionKey     = encoding.Symbol("x-opt-partition-key")
	annViaPartitionKey  = encoding.Symbol("x-opt-via-partition-key")
	annScheduledTime    = encoding.Symbol("x-opt-scheduled-enqueue-time")
	annDeadLetterSource = encoding.Symbol("x-opt-deadletter-source")
	annEnqueuedSeq      = encoding.Symbol("x-opt-enqueue-sequence-number")
)

// userPropIndexThreshold is the maximum number of application properties
// scanned linearly before lazily indexing them into maps. Most Service Bus
// messages carry <= 16 properties, so linear scan avoids map allocations.
const userPropIndexThreshold = 16

// envMessage exposes an encoded message to filters and actions.
type envMessage struct {
	env              *frames.Envelope
	seq              int64
	originSeq        int64
	enqueued         time.Time
	expiresAt        time.Time
	scheduled        time.Time
	partitionKey     string
	viaPartitionKey  string
	deadLetterSource string
	state            int
	size             int

	// Lazy maps built only when len(env.ApplicationProperties) > userPropIndexThreshold,
	// cleared and reused across messages in a batch.
	indexed  bool
	exactIdx map[string]int
	lowerIdx map[string]int
}

func nonEmptyStr(s string) (any, bool) {
	if s == "" {
		return "", false
	}
	return s, true
}

func (m *envMessage) findUserProperty(name string) int {
	props := m.env.ApplicationProperties
	if len(props) <= userPropIndexThreshold {
		return findProperty(props, name)
	}
	if !m.indexed {
		if m.exactIdx == nil {
			m.exactIdx = make(map[string]int, len(props))
			m.lowerIdx = make(map[string]int, len(props))
		} else {
			clear(m.exactIdx)
			clear(m.lowerIdx)
		}
		for i, e := range props {
			k, ok := e.Key.(string)
			if !ok {
				continue
			}
			if _, exists := m.exactIdx[k]; !exists {
				m.exactIdx[k] = i
			}
			lk := strings.ToLower(k)
			if _, exists := m.lowerIdx[lk]; !exists {
				m.lowerIdx[lk] = i
			}
		}
		m.indexed = true
	}
	if i, ok := m.exactIdx[name]; ok {
		return i
	}
	if i, ok := m.lowerIdx[strings.ToLower(name)]; ok {
		return i
	}
	return -1
}

func (m *envMessage) Property(scope filter.Scope, name string) (any, bool) {
	if scope == filter.User {
		i := m.findUserProperty(name)
		if i < 0 {
			return nil, false
		}
		return filterValue(m.env.ApplicationProperties[i].Value), true
	}
	p := m.env.Properties
	switch name {
	case "MessageId":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(MessageIDString(p.MessageID))
	case "CorrelationId":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(MessageIDString(p.CorrelationID))
	case "To":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(p.To)
	case "ReplyTo":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(p.ReplyTo)
	case "Label":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(p.Subject)
	case "SessionId":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(p.GroupID)
	case "ReplyToSessionId":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(p.ReplyToGroupID)
	case "ContentType":
		if p == nil {
			return "", false
		}
		return nonEmptyStr(string(p.ContentType))
	case "SequenceNumber":
		return m.seq, true
	case "EnqueuedSequenceNumber":
		if m.originSeq != 0 {
			return m.originSeq, true
		}
		return m.seq, true
	case "EnqueuedTimeUtc":
		return m.enqueued, true
	case "Size":
		return int64(m.size), true
	case "DeliveryCount":
		return int64(0), true
	case "State":
		return int64(m.state), true
	case "PartitionKey":
		if m.partitionKey != "" {
			return m.partitionKey, true
		}
		if v, ok := m.env.MessageAnnotations.Get(annPartitionKey); ok {
			if s, ok := v.(string); ok && s != "" {
				return s, true
			}
		}
	case "ViaPartitionKey":
		if m.viaPartitionKey != "" {
			return m.viaPartitionKey, true
		}
		if v, ok := m.env.MessageAnnotations.Get(annViaPartitionKey); ok {
			if s, ok := v.(string); ok && s != "" {
				return s, true
			}
		}
	case "DeadLetterSource":
		if m.deadLetterSource != "" {
			return m.deadLetterSource, true
		}
		if v, ok := m.env.MessageAnnotations.Get(annDeadLetterSource); ok {
			if s, ok := v.(string); ok && s != "" {
				return s, true
			}
		}
	case "ScheduledEnqueueTimeUtc":
		if v, ok := m.env.MessageAnnotations.Get(annScheduledTime); ok {
			return v, true
		}
		if !m.scheduled.IsZero() {
			return m.scheduled, true
		}
	case "TimeToLive":
		if h := m.env.Header; h != nil && h.TTL != nil {
			return *h.TTL, true
		}
	case "ExpiresAtUtc":
		if p != nil && !p.AbsoluteExpiryTime.IsZero() {
			return p.AbsoluteExpiryTime, true
		}
		if !m.expiresAt.IsZero() {
			return m.expiresAt, true
		}
	}
	return nil, false
}

func (m *envMessage) SetProperty(scope filter.Scope, name string, v any) error {
	if scope == filter.User {
		props := m.env.ApplicationProperties
		if i := findProperty(props, name); i >= 0 {
			props = append(props[:i:i], props[i+1:]...)
		}
		m.env.ApplicationProperties = append(props, encoding.MapEntry{Key: name, Value: amqpValue(v)})
		m.env.ApplicationPropertiesModified = true
		m.indexed = false
		return nil
	}
	if m.env.Properties == nil {
		m.env.Properties = &frames.Properties{}
	}
	p := m.env.Properties
	s, _ := v.(string)
	switch name {
	case "MessageId":
		p.MessageID = nilIfEmpty(s)
	case "CorrelationId":
		p.CorrelationID = nilIfEmpty(s)
	case "To":
		p.To = s
	case "ReplyTo":
		p.ReplyTo = s
	case "Label":
		p.Subject = s
	case "SessionId":
		p.GroupID = s
	case "ReplyToSessionId":
		p.ReplyToGroupID = s
	case "ContentType":
		p.ContentType = encoding.Symbol(s)
	default:
		return fmt.Errorf("broker: cannot set system property %s", name)
	}
	m.env.PropertiesModified = true
	return nil
}

func (m *envMessage) RemoveProperty(name string) {
	props := m.env.ApplicationProperties
	if i := findProperty(props, name); i >= 0 {
		m.env.ApplicationProperties = append(props[:i:i], props[i+1:]...)
		m.env.ApplicationPropertiesModified = true
		m.indexed = false
	}
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// findProperty finds an application property by name, preferring an exact
// match; property names in filters are case-insensitive.
func findProperty(props encoding.Map, name string) int {
	fold := -1
	for i, e := range props {
		k, ok := e.Key.(string)
		if !ok {
			continue
		}
		if k == name {
			return i
		}
		if fold < 0 && strings.EqualFold(k, name) {
			fold = i
		}
	}
	return fold
}

// filterValue converts an AMQP value to the types filters understand.
func filterValue(v any) any {
	switch v := v.(type) {
	case encoding.Symbol:
		return string(v)
	case encoding.UUID:
		return filter.GUID(v)
	case encoding.Char:
		return string(rune(v))
	}
	return v
}

// amqpValue converts a value produced by an action to its AMQP encoding.
func amqpValue(v any) any {
	if g, ok := v.(filter.GUID); ok {
		return encoding.UUID(g)
	}
	return v
}
