package flow

import (
	"bytes"
	"encoding/json"
	"math"
	"net"
	"strconv"
	"strings"
)

// Fallback reasons (label of sanzu_flow_fallback_total).
const (
	reasonDecode   = "decode"    // the record is not in the encoding the native decoder reads
	reasonValue    = "value"     // a value normalize would reject (address length, cast range, time)
	reasonEnum     = "enum"      // a flow type number without a name
	reasonMetadata = "metadata"  // kafka_partition / kafka_offset of an unexpected type
	reasonData     = "data"      // a data record the native path does not model (prefix organization)
	reasonErrored  = "errored"   // the message was already errored when it arrived
	reasonDataFile = "data_file" // a data file the core reads but the native path does not: every flow
)

var flowTypes = [...]string{"FLOWUNKNOWN", "SFLOW_5", "NETFLOW_V5", "NETFLOW_V9", "IPFIX"}

// Metric calls one enrich_* resource makes for one flow (see connect/processors/*.yaml): plain =
// the `@meta == null` case (lookups +1), dflt = exporter's sampling-default case (lookups +1,
// sampling_default +1), none = interface's both-indexes-0 case, full = the counter_by case with
// the values below and the age gauge, broken = the guard's catch (the core cannot be built).
const (
	mPlain = iota
	mDefault
	mNone
	mFull
	mBroken
	mAbsent // the processor was removed: no columns, flags or metrics
)

type stage struct {
	kind                   uint8
	looked, miss, err, def int64
}

// scratch is per-batch working memory.
type scratch struct {
	d       *data // the batch's snapshot
	r       rec
	addr    [3][]byte // exporter, src, dst address texts
	key     []byte
	ip      [16]byte
	missing [5]string
	nMiss   int
	row     []byte
	rows    []byte // the batch's rows, back to back
	ends    []int
	st      [4]stage
	cnt     [4][4]int64 // per enrich_* resource: lookups, misses, errors, sampling_default
	touched [4][4]bool
	counter [4]bool // whether this flow advances the processor's counter()
}

func (s *scratch) addMissing(f string, unique bool) {
	if unique {
		for _, m := range s.missing[:s.nMiss] {
			if m == f {
				return
			}
		}
	}
	s.missing[s.nMiss] = f
	s.nMiss++
}

// appendIP writes an address as the normalize `ip` map does: 0 bytes "::", 4 bytes
// "::ffff:a.b.c.d", 16 bytes 8 groups of 4 lower-case hex digits.
func appendIP(dst, b []byte) []byte {
	const hexd = "0123456789abcdef"
	switch len(b) {
	case 0:
		return append(dst, ':', ':')
	case 4:
		dst = append(dst, "::ffff:"...)
		for i, o := range b {
			if i > 0 {
				dst = append(dst, '.')
			}
			dst = strconv.AppendUint(dst, uint64(o), 10)
		}
		return dst
	}
	for i := 0; i < 16; i += 2 {
		if i > 0 {
			dst = append(dst, ':')
		}
		dst = append(dst, hexd[b[i]>>4], hexd[b[i]&15], hexd[b[i+1]>>4], hexd[b[i+1]&15])
	}
	return dst
}

// secs is the normalize `secs` map: ((n - n % 1e9) / 1e9).int64() with Bloblang's arithmetic
// (int64 modulo and subtraction, float64 division, .int64() refusing a fraction).
func secs(v uint64) (int64, bool) {
	if v > math.MaxInt64 {
		return 0, false
	}
	n := int64(v)
	f := float64(n-n%1000000000) / 1000000000
	if f-float64(int64(f)) != 0 {
		return 0, false
	}
	return int64(f), true
}

// metaInt reads kafka_partition / kafka_offset as `@k.int64()` would; present=false when the
// key is absent or null (normalize then deletes the column). ok=false: a type the native path
// does not model (Bloblang decides).
func metaInt(v any, has bool) (n int64, present, ok bool) {
	if !has || v == nil {
		return 0, false, true
	}
	switch t := v.(type) {
	case int:
		return int64(t), true, true
	case int64:
		return t, true, true
	case int32:
		return int64(t), true, true
	case string:
		i, err := strconv.ParseInt(t, 0, 64)
		return i, true, err == nil
	}
	return 0, true, false
}

// appendJSONString writes s as encoding/json (EscapeHTML off, as Benthos serializes messages)
// does: plain printable ASCII directly, anything else through encoding/json itself.
func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' {
			var b bytes.Buffer
			enc := json.NewEncoder(&b)
			enc.SetEscapeHTML(false)
			_ = enc.Encode(s) // a string always encodes
			return append(dst, bytes.TrimSuffix(b.Bytes(), []byte{'\n'})...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

func key(dst []byte, k string) []byte {
	dst = append(dst, '"')
	dst = append(dst, k...)
	return append(dst, '"', ':')
}

// v4Special and geoSpecial are geoip_special of connect/processors/geoip.yaml, on the address
// bytes behind the text (0 bytes = "::", 4 = "::ffff:a.b.c.d", 16 = hex groups).
func v4Special(a, b, c byte) bool {
	return a == 0 || a == 10 || a == 127 || a >= 224 ||
		(a == 100 && b >= 64 && b < 128) ||
		(a == 169 && b == 254) ||
		(a == 172 && b >= 16 && b < 32) ||
		(a == 192 && b == 168) ||
		(a == 192 && b == 0 && c == 0) ||
		(a == 198 && (b == 18 || b == 19))
}

func geoSpecial(b []byte) bool {
	switch len(b) {
	case 0:
		return true // "::"
	case 4:
		return v4Special(b[0], b[1], b[2])
	}
	zero10 := true
	for _, x := range b[:10] {
		if x != 0 {
			zero10 = false
			break
		}
	}
	if zero10 && b[10] == 0xff && b[11] == 0xff { // "0000:0000:0000:0000:0000:ffff:..."
		return v4Special(b[12], b[13], b[14])
	}
	if zero10 && b[10] == 0 && b[11] == 0 && b[12] == 0 && b[13] == 0 && b[14] == 0 && b[15] <= 1 {
		return true // all zero, or ...:0001
	}
	switch b[0] {
	case 0xff, 0xfc, 0xfd:
		return true
	case 0xfe:
		h := b[1] >> 4
		return h >= 8 && h <= 0xb
	}
	return false
}

// toIP is net.ParseIP of the text normalize wrote for b.
func toIP(dst *[16]byte, b []byte) net.IP {
	switch len(b) {
	case 0:
		*dst = [16]byte{}
	case 4:
		*dst = [16]byte{10: 0xff, 11: 0xff, 12: b[0], 13: b[1], 14: b[2], 15: b[3]}
	default:
		copy(dst[:], b)
	}
	return net.IP(dst[:])
}

// geoLook is geoip_look + its .catch(null): kind 0 = false (not looked up), 1 = record, 2 = error.
func (p *proc) geoLook(s *scratch, text string, addr []byte) (uint8, asnRec) {
	c := s.d.geoClass[geoBucket(text)]
	if c == "s" || (c == nil && geoSpecial(addr)) {
		return 0, asnRec{}
	}
	r, err := asn(s.d.geoDB, toIP(&s.ip, addr))
	if err != nil {
		return 2, asnRec{}
	}
	return 1, r
}

// prefLook is prefix_lookup + its .catch(...): the four columns and the flag (0, 'm', 'e');
// ok=false for a record the native path does not model.
func (p *proc) prefLook(s *scratch, text string, addr []byte) (f [4]string, flag byte, ok bool) {
	if s.d.prefExternal[prefBucket(text)] == true {
		return f, 0, true
	}
	r, err := asn(s.d.prefDB, toIP(&s.ip, addr))
	if err != nil {
		return f, 'e', true
	}
	switch r.num {
	case 1:
		parts := strings.Split(r.org, "|")
		if len(parts) != 4 {
			return f, 0, false
		}
		copy(f[:], parts)
		return f, 0, true
	case 0:
		return f, 0, true
	case 2:
		return f, 'm', true
	}
	return f, 'e', true
}

// build turns one flows-raw record into the row bytes the Bloblang path stores (decode,
// normalize, enrich_exporter, enrich_interface, enrich_geoip, enrich_prefix, compact), written
// to s.row. reason != "": the record is handed to the Bloblang path instead (nothing changed,
// no metric counted). The metric calls are left in s.st for apply.
func (p *proc) build(s *scratch, raw []byte, partV any, hasPart bool, offV any, hasOff bool) (reason string) {
	r := &s.r
	if !decodeRecord(raw, r) {
		return reasonDecode
	}
	if r.typ >= uint64(len(flowTypes)) {
		return reasonEnum
	}
	tr, ok1 := secs(r.timeReceived)
	ts, ok2 := secs(r.timeStart)
	te, ok3 := secs(r.timeEnd)
	if !ok1 || !ok2 || !ok3 ||
		r.srcPort > math.MaxUint16 || r.dstPort > math.MaxUint16 || r.proto > math.MaxUint8 ||
		r.tcpFlags > math.MaxUint16 || r.ipTos > math.MaxUint8 || r.fwdStatus > math.MaxUint8 {
		return reasonValue
	}
	for _, a := range [3][]byte{r.samplerAddr, r.srcAddr, r.dstAddr} {
		if l := len(a); l != 0 && l != 4 && l != 16 {
			return reasonValue
		}
	}
	part, hasP, ok := metaInt(partV, hasPart)
	if !ok {
		return reasonMetadata
	}
	off, hasO, ok := metaInt(offV, hasOff)
	if !ok {
		return reasonMetadata
	}
	ipVersion := 0
	switch r.etype {
	case 2048:
		ipVersion = 4
	case 34525:
		ipVersion = 6
	}
	s.addr[0] = appendIP(s.addr[0][:0], r.samplerAddr)
	s.addr[1] = appendIP(s.addr[1][:0], r.srcAddr)
	s.addr[2] = appendIP(s.addr[2][:0], r.dstAddr)
	exAddr, srcAddr, dstAddr := string(s.addr[0]), string(s.addr[1]), string(s.addr[2])
	s.nMiss = 0
	s.counter = [4]bool{}
	samplingRate := r.samplingRate

	// enrich_exporter (its guard when the core cannot be built: flag, sampling flag, count)
	var ex exporterEnt
	hit := false
	if s.d.mode[0] == modeAbsent {
		s.st[0] = stage{kind: mAbsent}
	} else if s.d.mode[0] == modeBroken {
		s.addMissing("exporter", true)
		if samplingRate == 0 {
			s.addMissing("sampling", true)
		}
		s.st[0] = stage{kind: mBroken}
	} else if ex, hit = s.d.exporters[exAddr]; !hit {
		s.addMissing("exporter", true)
		if samplingRate == 0 {
			s.addMissing("sampling", true)
		}
		s.st[0] = stage{kind: mFull, miss: 1}
	} else {
		var d int64
		if samplingRate == 0 {
			if ex.rate == "" {
				d = -1
			} else {
				d, _ = strconv.ParseInt(ex.rate, 0, 64) // validated at load
			}
		}
		if d > 0 {
			samplingRate = uint64(d)
		} else if d < 0 {
			s.addMissing("sampling", true)
		}
		s.counter[0] = true // counter() % 1000 == 1 decides between full and the cases below
		s.st[0] = stage{kind: mPlain}
		if d > 0 {
			s.st[0] = stage{kind: mDefault, def: 1}
		}
	}

	// enrich_interface
	var in, out ifaceEnt
	if s.d.mode[1] == modeAbsent {
		s.st[1] = stage{kind: mAbsent}
	} else if s.d.mode[1] == modeBroken {
		s.addMissing("interface", true)
		s.st[1] = stage{kind: mBroken}
	} else {
		inMiss, outMiss := false, false
		if r.inIf != 0 {
			s.key = strconv.AppendUint(append(append(s.key[:0], exAddr...), '/'), r.inIf, 10)
			in, hit = s.d.interfaces[string(s.key)]
			inMiss = !hit
		}
		if r.outIf != 0 {
			s.key = strconv.AppendUint(append(append(s.key[:0], exAddr...), '/'), r.outIf, 10)
			out, hit = s.d.interfaces[string(s.key)]
			outMiss = !hit
		}
		if inMiss || outMiss {
			s.addMissing("interface", true)
			s.st[1] = stage{kind: mFull, looked: 1, miss: 1}
		} else {
			s.counter[1] = true
			s.st[1] = stage{kind: mPlain}
			if r.inIf == 0 && r.outIf == 0 {
				s.st[1] = stage{kind: mNone}
			}
		}
	}

	// enrich_geoip
	srcAs, dstAs := r.srcAs, r.dstAs
	var scc, dcc string // "" unless a record
	if s.d.mode[2] == modeAbsent {
		s.st[2] = stage{kind: mAbsent}
	} else if s.d.mode[2] == modeBroken {
		s.addMissing("geoip", true)
		s.st[2] = stage{kind: mBroken}
	} else {
		sk, sr := p.geoLook(s, srcAddr, r.srcAddr)
		dk, dr := p.geoLook(s, dstAddr, r.dstAddr)
		scc, dcc = sr.org, dr.org
		// snum/dnum: the DB AS when the flow's is 0 (N7), else -1 (never 0)
		if r.srcAs == 0 && sr.num > 0 {
			srcAs = sr.num
		}
		if r.dstAs == 0 && dr.num > 0 {
			dstAs = dr.num
		}
		snum0, dnum0 := r.srcAs == 0 && sr.num == 0, r.dstAs == 0 && dr.num == 0
		gerr := sk == 2 || dk == 2
		if gerr || (sk != 0 && (scc == "" || snum0)) || (dk != 0 && (dcc == "" || dnum0)) {
			s.addMissing("geoip", false)
			s.st[2] = stage{kind: mFull, miss: 1}
			if gerr {
				s.st[2].err = 1
			}
		} else {
			s.counter[2] = true
			s.st[2] = stage{kind: mPlain}
		}
	}

	// enrich_prefix
	var sn, dn [4]string
	if s.d.mode[3] == modeAbsent {
		s.st[3] = stage{kind: mAbsent}
	} else if s.d.mode[3] == modeBroken {
		s.addMissing("prefix", true)
		s.st[3] = stage{kind: mBroken}
	} else {
		var sflag, dflag byte
		var ok bool
		if sn, sflag, ok = p.prefLook(s, srcAddr, r.srcAddr); !ok {
			return reasonData
		}
		if dn, dflag, ok = p.prefLook(s, dstAddr, r.dstAddr); !ok {
			return reasonData
		}
		if sflag != 0 || dflag != 0 {
			s.addMissing("prefix", true)
			s.st[3] = stage{kind: mFull, miss: 1}
			if sflag == 'e' || dflag == 'e' {
				s.st[3].err = 1
			}
		} else {
			s.counter[3] = true
			s.st[3] = stage{kind: mPlain}
		}
	}

	// compact: the row's keys in encoding/json (sorted) order
	b := append(s.row[:0], '{')
	b = strconv.AppendUint(key(b, "bytes"), r.bytes, 10)
	b = append(appendJSONString(key(append(b, ','), "dst_addr"), dstAddr), ',')
	b = append(strconv.AppendUint(key(b, "dst_as"), dstAs, 10), ',')
	b = append(appendJSONString(key(b, "dst_country"), dcc), ',')
	b = append(appendJSONString(key(b, "dst_net_name"), dn[0]), ',')
	b = append(appendJSONString(key(b, "dst_net_role"), dn[2]), ',')
	b = append(appendJSONString(key(b, "dst_net_site"), dn[1]), ',')
	b = append(appendJSONString(key(b, "dst_net_tenant"), dn[3]), ',')
	b = append(strconv.AppendUint(key(b, "dst_port"), r.dstPort, 10), ',')
	b = append(key(b, "enrich_missing"), '[')
	for i, m := range s.missing[:s.nMiss] {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendJSONString(b, m)
	}
	b = append(b, ']', ',')
	b = append(appendJSONString(key(b, "exporter_address"), exAddr), ',')
	b = append(appendJSONString(key(b, "exporter_name"), ex.name), ',')
	b = append(appendJSONString(key(b, "exporter_role"), ex.role), ',')
	b = append(appendJSONString(key(b, "exporter_site"), ex.site), ',')
	b = append(appendJSONString(key(b, "flow_type"), flowTypes[r.typ]), ',')
	b = append(strconv.AppendUint(key(b, "forwarding_status"), r.fwdStatus, 10), ',')
	b = append(appendJSONString(key(b, "in_if_boundary"), in.boundary), ',')
	b = append(appendJSONString(key(b, "in_if_description"), in.desc), ',')
	b = append(strconv.AppendUint(key(b, "in_if_index"), r.inIf, 10), ',')
	b = append(appendJSONString(key(b, "in_if_name"), in.name), ',')
	b = append(strconv.AppendUint(key(b, "in_if_speed"), in.speed, 10), ',')
	b = append(strconv.AppendUint(key(b, "ip_tos"), r.ipTos, 10), ',')
	b = append(strconv.AppendInt(key(b, "ip_version"), int64(ipVersion), 10), ',')
	if hasO {
		b = append(strconv.AppendInt(key(b, "kafka_offset"), off, 10), ',')
	}
	if hasP {
		b = append(strconv.AppendInt(key(b, "kafka_partition"), part, 10), ',')
	}
	b = append(appendJSONString(key(b, "out_if_boundary"), out.boundary), ',')
	b = append(appendJSONString(key(b, "out_if_description"), out.desc), ',')
	b = append(strconv.AppendUint(key(b, "out_if_index"), r.outIf, 10), ',')
	b = append(appendJSONString(key(b, "out_if_name"), out.name), ',')
	b = append(strconv.AppendUint(key(b, "out_if_speed"), out.speed, 10), ',')
	b = append(strconv.AppendUint(key(b, "packets"), r.packets, 10), ',')
	b = append(strconv.AppendUint(key(b, "proto"), r.proto, 10), ',')
	b = append(strconv.AppendUint(key(b, "sampling_rate"), samplingRate, 10), ',')
	b = append(appendJSONString(key(b, "src_addr"), srcAddr), ',')
	b = append(strconv.AppendUint(key(b, "src_as"), srcAs, 10), ',')
	b = append(appendJSONString(key(b, "src_country"), scc), ',')
	b = append(appendJSONString(key(b, "src_net_name"), sn[0]), ',')
	b = append(appendJSONString(key(b, "src_net_role"), sn[2]), ',')
	b = append(appendJSONString(key(b, "src_net_site"), sn[1]), ',')
	b = append(appendJSONString(key(b, "src_net_tenant"), sn[3]), ',')
	b = append(strconv.AppendUint(key(b, "src_port"), r.srcPort, 10), ',')
	b = append(strconv.AppendUint(key(b, "tcp_flags"), r.tcpFlags, 10), ',')
	b = append(strconv.AppendInt(key(b, "time_flow_end"), te, 10), ',')
	b = append(strconv.AppendInt(key(b, "time_flow_start"), ts, 10), ',')
	b = append(strconv.AppendInt(key(b, "time_received"), tr, 10), '}')
	s.row = b
	return ""
}
