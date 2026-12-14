// Package kafkapatch tests the patches to Redpanda Connect's kafka_franz input
// (../patches). It needs the patched module: without it the test fails.
//
//	go test -modfile="$(sh patches/apply.sh /tmp/sanzu-mod)" ./kafkapatch/
package kafkapatch

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	_ "github.com/redpanda-data/connect/v4/public/components/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A member that loses a partition while its poll loop still holds records of it
// must not commit over the new owner.
func TestStaleCommitAfterRevoke(t *testing.T) {
	if raceEnabled {
		// upstream's flush timer reads the batcher unlocked (patches/UPSTREAM-ISSUE.md)
		t.Skip("upstream data race in kafka_franz: run without -race (tests/connect_patches.sh)")
	}
	const topic, group = "flows-raw", "g"
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	prod, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	produce := func(p int32, n int) {
		var rs []*kgo.Record
		for range n {
			rs = append(rs, &kgo.Record{Topic: topic, Partition: p, Value: []byte("x")})
		}
		if err := prod.ProduceSync(ctx, rs...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	produce(0, 5000)
	produce(1, 5000)

	b := service.NewStreamBuilder()
	if err := b.AddInputYAML(fmt.Sprintf(`
kafka_franz:
  seed_brokers: [ %s ]
  topics: [ %s ]
  consumer_group: %s
  checkpoint_limit: 100000
  commit_period: 100ms
  batching: { count: 100, period: 100ms }
`, strings.Join(c.ListenAddrs(), ","), topic, group)); err != nil {
		t.Fatal(err)
	}
	var aBatches atomic.Int64
	if err := b.AddBatchConsumerFunc(func(context.Context, service.MessageBatch) error {
		aBatches.Add(1)
		time.Sleep(50 * time.Millisecond) // a sink slower than the input
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b.SetLoggerYAML(`level: OFF`)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	go a.Run(ctx)
	defer a.StopWithin(time.Second)
	for aBatches.Load() < 3 {
		time.Sleep(10 * time.Millisecond)
	}

	// B joins: A gives up one partition while its poll loop still holds records of it.
	var moved atomic.Int32
	moved.Store(-1)
	other, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(), kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			for _, ps := range m {
				for _, p := range ps {
					moved.Store(p)
				}
			}
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var bNext atomic.Int64
	go func() {
		for ctx.Err() == nil {
			f := other.PollFetches(ctx)
			f.EachRecord(func(r *kgo.Record) { bNext.Store(r.Offset + 1) })
			if f.NumRecords() > 0 {
				_ = other.CommitUncommittedOffsets(ctx)
			}
		}
	}()
	for bNext.Load() < 5000 {
		if ctx.Err() != nil {
			t.Fatal("B never read the moved partition")
		}
		time.Sleep(10 * time.Millisecond)
	}
	p := moved.Load()
	produce(p, 1000) // only B can have fetched these
	for bNext.Load() < 6000 {
		if ctx.Err() != nil {
			t.Fatal("B never read the records produced after it took over")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Let A work off everything it still holds, then read the group's offset.
	for last := int64(-1); last != aBatches.Load(); {
		last = aBatches.Load()
		time.Sleep(time.Second)
	}
	adm := kadm.NewClient(prod)
	os, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	o, _ := os.Lookup(topic, p)
	if o.At != 6000 {
		t.Fatalf("partition %d: committed %d after its new owner committed 6000 (A handled %d batches)", p, o.At, aBatches.Load())
	}
}
