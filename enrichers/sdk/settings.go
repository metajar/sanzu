package sdk

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// DefaultSettings are the SDK defaults (design section 5). StaleAfter is zero
// here: it resolves to 2 x SyncInterval for listed enrichers and to TTL for
// lookup-only entries.
var DefaultSettings = Settings{
	SyncInterval:    10 * time.Minute,
	PreloadWait:     2 * time.Minute,
	MaxDeleteRatio:  0.10,
	MaxDeleteFloor:  10,
	TTL:             15 * time.Minute,
	NegativeTTL:     time.Minute,
	WaitBudget:      20 * time.Millisecond,
	WaitAllowance:   50 * time.Millisecond,
	SourceRPS:       20,
	MaxInFlight:     8,
	Timeout:         5 * time.Second,
	ListTimeout:     5 * time.Minute,
	MaxBytes:        256 << 20,
	BreakerFailures: 5,
	BreakerCooldown: 30 * time.Second,
}

// settingKeys maps the snake_case YAML name of a Settings field to its index.
var settingKeys = func() map[string]int {
	names := map[string]string{
		"SyncInterval": "sync_interval", "PreloadWait": "preload_wait", "StaleAfter": "stale_after",
		"MaxDeleteRatio": "max_delete_ratio", "MaxDeleteFloor": "max_delete_floor", "TTL": "ttl", "NegativeTTL": "negative_ttl",
		"WaitBudget": "wait_budget", "WaitAllowance": "wait_allowance", "SourceRPS": "source_rps",
		"MaxInFlight": "max_in_flight", "Timeout": "timeout", "ListTimeout": "list_timeout",
		"MaxBytes": "max_bytes", "BreakerFailures": "breaker_failures",
		"BreakerCooldown": "breaker_cooldown", "LookupUnlisted": "lookup_unlisted",
		"SnapshotDir": "snapshot_dir",
	}
	t := reflect.TypeFor[Settings]()
	m := map[string]int{}
	for i := range t.NumField() {
		n, ok := names[t.Field(i).Name]
		if !ok {
			panic("sdk: Settings field without a YAML name: " + t.Field(i).Name)
		}
		m[n] = i
	}
	return m
}()

// mergeSettings returns base with every non-zero field of over applied.
func mergeSettings(base, over Settings) Settings {
	b := reflect.ValueOf(&base).Elem()
	o := reflect.ValueOf(over)
	for i := range o.NumField() {
		if !o.Field(i).IsZero() {
			b.Field(i).Set(o.Field(i))
		}
	}
	return base
}

// setSetting parses text into the Settings field named key.
func setSetting(s *Settings, key, text string) error {
	f := reflect.ValueOf(s).Elem().Field(settingKeys[key])
	if key == "max_bytes" {
		n, err := parseBytes(text)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		f.SetInt(n)
		return nil
	}
	if err := setValue(f, text); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	return nil
}

func parseBytes(text string) (int64, error) {
	mult := int64(1)
	for suffix, m := range map[string]int64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30} {
		if t, ok := strings.CutSuffix(text, suffix); ok {
			text, mult = strings.TrimSpace(t), m
		}
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n < 0 || n > (1<<62)/mult {
		return 0, fmt.Errorf("not a byte size (e.g. 268435456 or 256MiB)")
	}
	return n * mult, nil
}

// validate reports settings the runtime cannot run with.
func (s Settings) validate() error {
	var bad []string
	pos := func(name string, ok bool) {
		if !ok {
			bad = append(bad, name)
		}
	}
	pos("sync_interval", s.SyncInterval > 0)
	pos("preload_wait", s.PreloadWait >= 0)
	pos("stale_after", s.StaleAfter >= 0)
	pos("max_delete_ratio", s.MaxDeleteRatio >= 0 && s.MaxDeleteRatio <= 1)
	pos("max_delete_floor", s.MaxDeleteFloor >= 0)
	pos("ttl", s.TTL > 0)
	pos("negative_ttl", s.NegativeTTL >= 0)
	pos("wait_budget", s.WaitBudget >= 0)
	pos("wait_allowance", s.WaitAllowance >= 0)
	pos("source_rps", s.SourceRPS > 0)
	pos("max_in_flight", s.MaxInFlight > 0 && s.MaxInFlight <= 1024)
	pos("timeout", s.Timeout > 0)
	pos("list_timeout", s.ListTimeout > 0)
	pos("max_bytes", s.MaxBytes > 0)
	pos("breaker_failures", s.BreakerFailures > 0)
	pos("breaker_cooldown", s.BreakerCooldown > 0)
	if bad != nil {
		return fmt.Errorf("invalid setting(s): %s", strings.Join(bad, ", "))
	}
	return nil
}

// Map renders the settings under their YAML names (manifest, CLI, docs).
func (s Settings) Map() map[string]any {
	v := reflect.ValueOf(s)
	m := map[string]any{}
	for name, i := range settingKeys {
		if d, ok := v.Field(i).Interface().(time.Duration); ok {
			m[name] = d.String()
		} else {
			m[name] = v.Field(i).Interface()
		}
	}
	return m
}

// setValue parses a YAML scalar into a config or settings field.
func setValue(f reflect.Value, text string) error {
	if f.Type() == reflect.TypeFor[time.Duration]() {
		d, err := time.ParseDuration(text)
		if err != nil {
			return fmt.Errorf("not a duration (e.g. 10m, 20ms)")
		}
		f.SetInt(int64(d))
		return nil
	}
	switch f.Kind() {
	case reflect.String:
		f.SetString(text)
	case reflect.Bool:
		b, err := parseBool(text)
		if err != nil {
			return err
		}
		f.SetBool(b)
	case reflect.Int, reflect.Int64:
		n, err := strconv.ParseInt(text, 10, f.Type().Bits())
		if err != nil {
			return fmt.Errorf("not an integer")
		}
		f.SetInt(n)
	case reflect.Uint64:
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return fmt.Errorf("not an unsigned integer")
		}
		f.SetUint(n)
	case reflect.Float64:
		n, err := strconv.ParseFloat(text, 64)
		if err != nil || n != n {
			return fmt.Errorf("not a number")
		}
		f.SetFloat(n)
	default:
		return fmt.Errorf("unsupported type %s", f.Type())
	}
	return nil
}

func parseBool(text string) (bool, error) {
	switch strings.ToLower(text) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("not a boolean")
}
