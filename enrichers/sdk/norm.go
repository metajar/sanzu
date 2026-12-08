package sdk

import (
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
)

// Key normalizers selected by `sanzu:"...,norm=<name>"`. Each is applied to row
// keys and to listed keys alike, and is idempotent.
var normalizers = map[string]func(string) string{
	"lower":     normLower,
	"shorthost": normShortHost,
	"ifname":    normIfName,
}

func normLower(s string) string { return strings.ToLower(s) }

// normShortHost lower-cases a host name and drops its domain
// ("SW1.example.net" -> "sw1"). An IP address keeps its dots.
func normShortHost(s string) string {
	s = strings.TrimSpace(strings.ToLower(s))
	i := strings.IndexByte(s, '.')
	if i <= 0 {
		return s
	}
	if _, err := netip.ParseAddr(s); err == nil {
		return s
	}
	return strings.TrimSpace(s[:i])
}

// ifPrefixes maps a lower-case interface type word (full or abbreviated) to the
// canonical full word. It applies only when a unit number follows directly, so
// Junos names such as "et-0/0/0" and "ge-0/0/0" are never rewritten.
var ifPrefixes = func() map[string]string {
	m := map[string]string{}
	for full, short := range map[string][]string{
		"ethernet":                   {"et", "eth"},
		"fastethernet":               {"fa", "fas"},
		"gigabitethernet":            {"gi", "gig", "gige"},
		"twogigabitethernet":         {"tw"},
		"fivegigabitethernet":        {"fi"},
		"tengigabitethernet":         {"te", "ten", "tengig", "tengige"},
		"twentyfivegigabitethernet":  {"twe", "twentyfivegig", "twentyfivegige"},
		"fortygigabitethernet":       {"fo", "fortygig", "fortygige"},
		"hundredgigabitethernet":     {"hu", "hun", "hundredgig", "hundredgige"},
		"fourhundredgigabitethernet": {"fh", "fourhundredgig", "fourhundredgige"},
		"port-channel":               {"po"},
		"bundle-ether":               {"be"},
		"loopback":                   {"lo"},
		"vlan":                       {"vl"},
		"tunnel":                     {"tu"},
		"serial":                     {"se"},
		"management":                 {"ma"},
		"mgmteth":                    {"mg"},
		"null":                       {"nu"},
	} {
		m[full] = full
		for _, s := range short {
			m[s] = full
		}
	}
	return m
}()

// normIfName canonicalizes a vendor interface name: lower case, no blank between
// type and unit, abbreviated types expanded ("Gi0/0/1" -> "gigabitethernet0/0/1").
func normIfName(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	// The type word: letters, with inner hyphens ("port-channel").
	i := 0
	for i < len(s) && (isLower(s[i]) || (s[i] == '-' && i > 0 && i+1 < len(s) && isLower(s[i+1]))) {
		i++
	}
	if i == 0 {
		return s
	}
	j := i
	for j < len(s) && s[j] == ' ' {
		j++
	}
	if j >= len(s) || s[j] < '0' || s[j] > '9' {
		return s
	}
	full, ok := ifPrefixes[s[:i]]
	if !ok {
		if j == i {
			return s
		}
		full = s[:i]
	}
	if full == s[:i] && j == i {
		return s
	}
	return full + s[j:]
}

func isLower(c byte) bool { return c >= 'a' && c <= 'z' }

// normMemo remembers normalized forms. A network has a bounded set of names that
// every flow repeats, and normalizing one allocates.
type normMemo struct {
	m sync.Map // raw string -> normalized string
	n atomic.Int64
}

const normMemoMax = 100_000

func (c *normMemo) apply(s string, fns []func(string) string) string {
	if v, ok := c.m.Load(s); ok {
		return v.(string)
	}
	out := s
	for _, fn := range fns {
		out = fn(out)
	}
	if c.n.Load() < normMemoMax {
		if _, had := c.m.LoadOrStore(strings.Clone(s), strings.Clone(out)); !had {
			c.n.Add(1)
		}
	}
	return out
}
