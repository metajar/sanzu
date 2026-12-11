package flow

import "math"

// rec holds the FlowMessage fields that the normalize mapping reads. Every other field of
// connect/proto/flow.proto is validated and skipped.
//
// The decoder is deliberately STRICTER than the protobuf processor (hyperpb): it accepts only
// the encodings goflow2 writes (minimal varints, each singular field at most once, the record
// exactly one length-prefixed FlowMessage, known fields with their declared wire type). Anything
// else returns false and the message goes through the Bloblang path, which then decides
// (decodes it the same way, or errors it with its own text). So for every record this decoder
// accepts, its reading must equal hyperpb's: FuzzFlow checks that.
type rec struct {
	typ                              uint64
	timeReceived, timeStart, timeEnd uint64
	samplingRate, bytes, packets     uint64
	samplerAddr, srcAddr, dstAddr    []byte
	inIf, outIf, srcPort, dstPort    uint64
	srcAs, dstAs, etype, proto       uint64
	tcpFlags, ipTos, fwdStatus       uint64
}

// varint reads a minimally encoded base-128 varint (as protowire.ConsumeVarint, plus: no
// redundant trailing 0x80/0x00 groups). n <= 0: truncated, overlong or non-minimal.
func varint(b []byte) (v uint64, n int) {
	if len(b) > 0 && b[0] < 0x80 {
		return uint64(b[0]), 1
	}
	var s uint
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		if i == 9 && c > 1 {
			return 0, -1
		}
		v |= uint64(c&0x7f) << s
		if c < 0x80 {
			if c == 0 { // a multi-byte varint ending in 0x00 is not minimal
				return 0, -1
			}
			return v, i + 1
		}
		s += 7
	}
	return 0, -1
}

// Field kinds of FlowMessage.
const (
	kUnknown = iota
	kU64          // singular uint64 (varint)
	kU32          // singular uint32 (varint, must fit 32 bits)
	kEnum         // singular enum (varint, must fit int32 and be >= 0)
	kBytes        // singular bytes
	kRepU32       // repeated uint32 (varint or packed)
	kRepEnum      // repeated enum (varint or packed)
	kRepBytes     // repeated bytes
)

// kinds is indexed by field number (flow.proto); numbers above it are unknown fields.
var kinds = func() [113]uint8 {
	var k [113]uint8
	for _, n := range []int{110, 3, 111, 112, 9, 10, 27, 28} {
		k[n] = kU64
	}
	for _, n := range []int{4, 30, 20, 21, 22, 18, 19, 33, 34, 29, 23, 24, 25, 38, 26, 31, 32, 37, 35, 36, 14, 15, 13, 16, 17, 70, 71, 106} {
		k[n] = kU32
	}
	k[1] = kEnum
	for _, n := range []int{11, 6, 7, 12, 100} {
		k[n] = kBytes
	}
	for _, n := range []int{101, 102, 80, 81, 104} {
		k[n] = kRepU32
	}
	k[103] = kRepEnum
	k[82], k[105] = kRepBytes, kRepBytes
	return k
}()

// decodeRecord reads one flows-raw record: <varint length><FlowMessage>, nothing after it.
func decodeRecord(raw []byte, r *rec) bool {
	l, n := varint(raw)
	if n <= 0 || l != uint64(len(raw)-n) {
		return false
	}
	return decodeFlow(raw[n:], r)
}

func decodeFlow(b []byte, r *rec) bool {
	*r = rec{}
	var seen [2]uint64 // singular known fields already read (by field number)
	for len(b) > 0 {
		tag, n := varint(b)
		if n <= 0 {
			return false
		}
		b = b[n:]
		num, wt := tag>>3, tag&7
		// Field numbers are 1..2^29-1, but hyperpb (the decode operator on amd64/arm64) rejects
		// some large unknown ones depending on the field before them (a tag of 5 bytes, or of 4
		// with a high 4th byte, right after a known field: "variable length integer overflow").
		// Tags of at most 3 bytes (field numbers < 2^18; flow.proto's highest is 112) are read
		// by both decoders alike; a record with a larger one is handed over.
		if num == 0 || num >= 1<<18 {
			return false
		}
		kind := uint8(kUnknown)
		if num < uint64(len(kinds)) {
			kind = kinds[num]
		}
		switch kind {
		case kU64, kU32, kEnum, kBytes:
			if seen[num>>6]&(1<<(num&63)) != 0 {
				return false
			}
			seen[num>>6] |= 1 << (num & 63)
		}
		switch kind {
		case kU64, kU32, kEnum:
			if wt != 0 {
				return false
			}
			v, n := varint(b)
			if n <= 0 || (kind == kU32 && v > math.MaxUint32) || (kind == kEnum && v > math.MaxInt32) {
				return false
			}
			b = b[n:]
			switch num {
			case 1:
				r.typ = v
			case 110:
				r.timeReceived = v
			case 111:
				r.timeStart = v
			case 112:
				r.timeEnd = v
			case 3:
				r.samplingRate = v
			case 9:
				r.bytes = v
			case 10:
				r.packets = v
			case 18:
				r.inIf = v
			case 19:
				r.outIf = v
			case 21:
				r.srcPort = v
			case 22:
				r.dstPort = v
			case 14:
				r.srcAs = v
			case 15:
				r.dstAs = v
			case 30:
				r.etype = v
			case 20:
				r.proto = v
			case 26:
				r.tcpFlags = v
			case 23:
				r.ipTos = v
			case 24:
				r.fwdStatus = v
			}
		case kBytes, kRepBytes:
			if wt != 2 {
				return false
			}
			v, ok := lenDelimited(&b)
			if !ok {
				return false
			}
			switch num {
			case 11:
				r.samplerAddr = v
			case 6:
				r.srcAddr = v
			case 7:
				r.dstAddr = v
			}
		case kRepU32, kRepEnum:
			max := uint64(math.MaxUint32)
			if kind == kRepEnum {
				max = math.MaxInt32
			}
			switch wt {
			case 0:
				v, n := varint(b)
				if n <= 0 || v > max {
					return false
				}
				b = b[n:]
			case 2:
				p, ok := lenDelimited(&b)
				if !ok {
					return false
				}
				for len(p) > 0 {
					v, n := varint(p)
					if n <= 0 || v > max {
						return false
					}
					p = p[n:]
				}
			default:
				return false
			}
		default: // unknown field: skip it (wire types 0, 1, 2, 5 only)
			switch wt {
			case 0:
				_, n := varint(b)
				if n <= 0 {
					return false
				}
				b = b[n:]
			case 1:
				if len(b) < 8 {
					return false
				}
				b = b[8:]
			case 2:
				if _, ok := lenDelimited(&b); !ok {
					return false
				}
			case 5:
				if len(b) < 4 {
					return false
				}
				b = b[4:]
			default:
				return false
			}
		}
	}
	return true
}

func lenDelimited(b *[]byte) ([]byte, bool) {
	l, n := varint(*b)
	if n <= 0 || l > uint64(len(*b)-n) {
		return nil, false
	}
	v := (*b)[n : n+int(l)]
	*b = (*b)[n+int(l):]
	return v, true
}
