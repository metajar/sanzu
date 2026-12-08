package sdk

// Snapshot warm start: the last accepted table on disk, so that a restart does
// not depend on the source being up. Entries keep the time they were listed.

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"unsafe"
)

const snapshotMagic = "sanzu-enrich-snapshot"
const snapshotVersion = 1

type snapshotHeader struct {
	Magic    string `json:"magic"`
	Version  int    `json:"version"`
	Enricher string `json:"enricher"`
	Schema   string `json:"schema"`
	Fetched  int64  `json:"fetched_at"`
	Entries  int    `json:"entries"`
}

type snapshotEntry struct {
	K         []any  `json:"k,omitempty"`
	P         string `json:"p,omitempty"`
	V         []any  `json:"v,omitempty"`
	Ambiguous bool   `json:"a,omitempty"`
	Invalid   bool   `json:"x,omitempty"`
}

type snapshotEnd struct {
	End int `json:"end"`
}

// schemaHash changes whenever a snapshot's keys or values would mean something
// else: the Key or Out shape, the bindings, or the non-secret configuration.
func (e *enricher[K]) schemaHash() string {
	h := sha256.New()
	fmt.Fprintf(h, "%s prefix=%t\n", e.name, e.src.prefixes != nil)
	for _, f := range e.def.keys {
		fmt.Fprintf(h, "k %s %d %s\n", f.name, f.kind, strings.Join(f.norms, ","))
	}
	for _, f := range e.def.outs {
		fmt.Fprintf(h, "o %s %d %t\n", f.name, f.kind, f.highcard)
	}
	fmt.Fprintf(h, "c %s\n", e.configHash)
	return hex.EncodeToString(h.Sum(nil))[:32]
}

func (e *enricher[K]) snapshotPath() string {
	return filepath.Join(e.settings.SnapshotDir, e.name+".snap")
}

func (e *enricher[K]) saveSnapshot(t *table[K]) {
	if e.settings.SnapshotDir == "" {
		return
	}
	if _, err := safeCall(func() (struct{}, error) { return struct{}{}, e.writeSnapshot(t) }); err != nil {
		e.log.Warnf("enricher %s: writing the snapshot: %v", e.name, err)
	}
}

func (e *enricher[K]) writeSnapshot(t *table[K]) (err error) {
	if err := os.MkdirAll(e.settings.SnapshotDir, 0o750); err != nil {
		return err
	}
	f, err := os.CreateTemp(e.settings.SnapshotDir, e.name+".snap.tmp*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(f.Name())
		}
	}()
	w := bufio.NewWriterSize(f, 1<<16)
	enc := json.NewEncoder(w)
	if err := enc.Encode(snapshotHeader{snapshotMagic, snapshotVersion, e.name, e.schemaHash(), t.fetched, t.size()}); err != nil {
		return err
	}
	entry := func(se snapshotEntry, idx uint32) error {
		switch idx {
		case idxAmbiguous:
			se.Ambiguous = true
		case idxInvalid:
			se.Invalid = true
		default:
			se.V = t.at(idx)
		}
		return enc.Encode(se)
	}
	for k, idx := range t.keys {
		m := keyValues(unsafe.Pointer(&k), e.def.keys)
		se := snapshotEntry{K: make([]any, len(e.def.keys))}
		for i, kf := range e.def.keys {
			se.K[i] = m[kf.name]
		}
		if err := entry(se, idx); err != nil {
			return err
		}
	}
	for p, idx := range t.pfx {
		if err := entry(snapshotEntry{P: p.String()}, idx); err != nil {
			return err
		}
	}
	if err := enc.Encode(snapshotEnd{t.size()}); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), e.snapshotPath())
}

func (e *enricher[K]) loadSnapshot() {
	if e.settings.SnapshotDir == "" {
		return
	}
	t, err := safeCall(e.readSnapshot)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		e.log.Warnf("enricher %s: snapshot ignored: %v", e.name, err)
	default:
		e.install(t)
		e.log.Infof("enricher %s: loaded %d entries from the snapshot", e.name, t.size())
	}
}

func (e *enricher[K]) readSnapshot() (*table[K], error) {
	f, err := os.Open(e.snapshotPath())
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReaderSize(f, 1<<16))
	dec.UseNumber()
	var h snapshotHeader
	if err := dec.Decode(&h); err != nil {
		return nil, err
	}
	if h.Magic != snapshotMagic || h.Version != snapshotVersion || h.Enricher != e.name {
		return nil, errors.New("not a snapshot of this enricher and version")
	}
	if h.Schema != e.schemaHash() {
		return nil, errors.New("the key, outputs, bindings or config changed since it was written")
	}
	b := newBuilder[K](e.def, e.settings.MaxBytes)
	for i := 0; i < h.Entries; i++ {
		var se snapshotEntry
		if err := dec.Decode(&se); err != nil {
			return nil, fmt.Errorf("truncated or corrupt at entry %d: %w", i, err)
		}
		var vals []any
		if !se.Ambiguous && !se.Invalid {
			if len(se.V) != len(e.def.outs) {
				return nil, fmt.Errorf("entry %d has the wrong width", i)
			}
			vals = make([]any, len(se.V))
			for j, v := range se.V {
				if vals[j], err = coerce(e.def.outs[j].kind, v); err != nil {
					return nil, err
				}
			}
		}
		var k K
		var p netip.Prefix
		isPrefix := e.src.prefixes != nil
		if isPrefix {
			if p, err = netip.ParsePrefix(se.P); err != nil {
				return nil, err
			}
			b.addPrefix(p, vals)
		} else {
			if err := setDynamicKey(unsafe.Pointer(&k), e.def.keys, se.K); err != nil {
				return nil, err
			}
			b.add(k, vals)
		}
		if se.Ambiguous {
			if isPrefix {
				b.t.pfx[p] = idxAmbiguous
			} else {
				b.t.keys[k] = idxAmbiguous
			}
		}
	}
	var end snapshotEnd
	if err := dec.Decode(&end); err != nil || end.End != h.Entries {
		return nil, errors.New("truncated: no end marker")
	}
	if b.over {
		return nil, errors.New("larger than max_bytes")
	}
	return b.finish(min(h.Fetched, e.now())), nil
}
