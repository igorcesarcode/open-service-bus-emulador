package filter

// CorrelationFilter matches messages whose properties equal every set
// field. String comparisons are case-sensitive.
type CorrelationFilter struct {
	CorrelationID    string `json:"correlationId,omitempty"`
	MessageID        string `json:"messageId,omitempty"`
	To               string `json:"to,omitempty"`
	ReplyTo          string `json:"replyTo,omitempty"`
	Subject          string `json:"subject,omitempty"`
	SessionID        string `json:"sessionId,omitempty"`
	ReplyToSessionID string `json:"replyToSessionId,omitempty"`
	ContentType      string `json:"contentType,omitempty"`
	Properties       Values `json:"properties,omitempty"`
}

type corrSysCheck struct {
	name string
	want string
}

type corrPropCheck struct {
	name string
	want any
}

// CompiledCorrelationFilter is a pre-compiled CorrelationFilter holding only
// the non-empty system property checks and pre-normalized user properties.
type CompiledCorrelationFilter struct {
	sys   []corrSysCheck
	props []corrPropCheck
}

// Compile pre-computes the active conditions of f for repeated evaluation.
func (f *CorrelationFilter) Compile() *CompiledCorrelationFilter {
	if f == nil {
		return &CompiledCorrelationFilter{}
	}
	c := &CompiledCorrelationFilter{}
	addSys := func(name, want string) {
		if want != "" {
			c.sys = append(c.sys, corrSysCheck{name: name, want: want})
		}
	}
	addSys("CorrelationId", f.CorrelationID)
	addSys("MessageId", f.MessageID)
	addSys("To", f.To)
	addSys("ReplyTo", f.ReplyTo)
	addSys("Label", f.Subject)
	addSys("SessionId", f.SessionID)
	addSys("ReplyToSessionId", f.ReplyToSessionID)
	addSys("ContentType", f.ContentType)
	if len(f.Properties) > 0 {
		c.props = make([]corrPropCheck, 0, len(f.Properties))
		for name, want := range f.Properties {
			c.props = append(c.props, corrPropCheck{name: name, want: normalize(want)})
		}
	}
	return c
}

// MatchAll reports whether c has no conditions and therefore matches every message.
func (c *CompiledCorrelationFilter) MatchAll() bool {
	return c == nil || (len(c.sys) == 0 && len(c.props) == 0)
}

// Match reports whether m matches every condition of c.
func (c *CompiledCorrelationFilter) Match(m Message) bool {
	if c == nil {
		return true
	}
	for _, s := range c.sys {
		if !matchSysProp(m, s.name, s.want) {
			return false
		}
	}
	for _, p := range c.props {
		v, ok := m.Property(User, p.name)
		if !ok || compare("=", normalize(v), p.want) != true {
			return false
		}
	}
	return true
}

func matchSysProp(m Message, name, want string) bool {
	v, ok := m.Property(System, name)
	if !ok {
		return false
	}
	if s, isStr := v.(string); isStr {
		return s == want
	}
	s, isStr := normalize(v).(string)
	return isStr && s == want
}

// Match reports whether m matches every condition of f. A filter without
// conditions matches every message.
func (f *CorrelationFilter) Match(m Message) bool {
	if f == nil {
		return true
	}
	if f.CorrelationID != "" && !matchSysProp(m, "CorrelationId", f.CorrelationID) {
		return false
	}
	if f.MessageID != "" && !matchSysProp(m, "MessageId", f.MessageID) {
		return false
	}
	if f.To != "" && !matchSysProp(m, "To", f.To) {
		return false
	}
	if f.ReplyTo != "" && !matchSysProp(m, "ReplyTo", f.ReplyTo) {
		return false
	}
	if f.Subject != "" && !matchSysProp(m, "Label", f.Subject) {
		return false
	}
	if f.SessionID != "" && !matchSysProp(m, "SessionId", f.SessionID) {
		return false
	}
	if f.ReplyToSessionID != "" && !matchSysProp(m, "ReplyToSessionId", f.ReplyToSessionID) {
		return false
	}
	if f.ContentType != "" && !matchSysProp(m, "ContentType", f.ContentType) {
		return false
	}
	for name, want := range f.Properties {
		v, ok := m.Property(User, name)
		if !ok || compare("=", normalize(v), normalize(want)) != true {
			return false
		}
	}
	return true
}
