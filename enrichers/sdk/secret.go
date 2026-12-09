package sdk

// Extra redaction so a Secret cannot leak through %#v, JSON or YAML dumps of a
// Config. Reveal is the only way to read it.

// GoString redacts %#v.
func (Secret) GoString() string { return `sdk.Secret("[redacted]")` }

// MarshalJSON redacts JSON encoding.
func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"[redacted]"`), nil }

// MarshalYAML redacts YAML encoding.
func (Secret) MarshalYAML() (any, error) { return "[redacted]", nil }
