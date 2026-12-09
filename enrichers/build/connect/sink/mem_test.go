package sinkout

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// A row as the pipeline leaves it (docs/schema.md: ~65 columns): numbers, strings, empty enrichments.
func pipelineRow(i int) map[string]any {
	m := map[string]any{
		"time_received": int64(1796806685), "time_flow_start": int64(1796806675), "time_flow_end": int64(1796806685),
		"sampling_rate": uint64(1000), "flow_type": "IPFIX", "exporter_address": "fd5a:0:0:1::1",
		"exporter_name": "", "exporter_site": "", "exporter_role": "", "in_if_index": uint32(3), "out_if_index": uint32(4),
		"in_if_name": "", "in_if_description": "", "in_if_boundary": "", "out_if_name": "", "out_if_description": "", "out_if_boundary": "",
		"in_if_speed": 0, "out_if_speed": 0, "src_addr": fmt.Sprintf("::ffff:10.0.%d.%d", i>>8&255, i&255), "dst_addr": "2001:db8::1",
		"src_port": uint16(443), "dst_port": uint16(51000), "src_as": uint32(0), "dst_as": uint32(0), "src_country": "", "dst_country": "",
		"src_net_name": "", "src_net_site": "", "src_net_role": "", "src_net_tenant": "", "dst_net_name": "", "dst_net_site": "", "dst_net_role": "", "dst_net_tenant": "",
		"ip_version": 6, "proto": uint8(6), "tcp_flags": uint16(0), "ip_tos": uint8(0), "forwarding_status": uint8(0),
		"bytes": uint64(1000 + i%1000), "packets": uint64(1 + i%7), "kafka_partition": int64(i % 24), "kafka_offset": int64(i),
		"enrich_missing": []any{},
	}
	for _, k := range []string{"a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9", "a10", "a11", "a12", "a13", "a14", "a15", "a16"} {
		m[k] = ""
	}
	return m
}

func setMeta(m *service.Message, i int) {
	m.MetaSetMut("kafka_key", "fd5a:0:0:1::1")
	m.MetaSetMut("kafka_topic", "flows-raw")
	m.MetaSetMut("kafka_partition", fmt.Sprint(i%24))
	m.MetaSetMut("kafka_offset", fmt.Sprint(i))
	m.MetaSetMut("kafka_timestamp_ms", "1796806685000")
	m.MetaSetMut("kafka_timestamp_unix", "1796806685")
	m.MetaSetMut("kafka_tombstone_message", "false")
	m.MetaSetMut("kafka_lag", "1234")
	m.MetaSetMut(SeqMeta, "17")
}

func heap() uint64 {
	runtime.GC()
	runtime.GC()
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	return s.HeapAlloc
}

// TestBytesPerMessage prints what one in-flight message costs in each state (run with -v).
func TestBytesPerMessage(t *testing.T) {
	const n = 20000
	raw := make([]byte, 180)
	measure := func(name string, mk func(i int) *service.Message) {
		base := heap()
		keep := make([]*service.Message, n)
		for i := range keep {
			keep[i] = mk(i)
		}
		got := heap()
		t.Logf("%-58s %5d bytes/message", name, (got-base)/n)
		runtime.KeepAlive(keep)
	}
	measure("input: raw 180 B + kafka metadata (9 keys)", func(i int) *service.Message {
		m := service.NewMessage(append([]byte(nil), raw...))
		setMeta(m, i)
		return m
	})
	measure("after pipeline: structured map + metadata", func(i int) *service.Message {
		m := service.NewMessage(nil)
		m.SetStructuredMut(pipelineRow(i))
		setMeta(m, i)
		return m
	})
	measure("after pipeline + sanzu_raw still in metadata", func(i int) *service.Message {
		m := service.NewMessage(nil)
		m.SetStructuredMut(pipelineRow(i))
		setMeta(m, i)
		m.MetaSetMut("sanzu_raw", append([]byte(nil), raw...))
		return m
	})
	measure("after pipeline, serialized to bytes (map dropped)", func(i int) *service.Message {
		m := service.NewMessage(nil)
		m.SetStructuredMut(pipelineRow(i))
		b, _ := m.AsBytes()
		m2 := service.NewMessage(append([]byte(nil), b...))
		setMeta(m2, i)
		return m2
	})
	measure("map + AsBytes cached (what the sink's toRow leaves)", func(i int) *service.Message {
		m := service.NewMessage(nil)
		m.SetStructuredMut(pipelineRow(i))
		setMeta(m, i)
		_, _ = m.AsBytes()
		return m
	})
}
