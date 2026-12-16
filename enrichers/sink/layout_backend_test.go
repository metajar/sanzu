package sink

import (
	"context"
	"slices"
	"testing"
)

// While the cluster has another layout than the one Check returned, the backend goes on with the shards that the
// claims under way know: their replicas, and no new host among them. Within the layout, replicas come and go.
func TestBackendKeepsTheLayoutOfCheck(t *testing.T) {
	ctx := context.Background()
	newPod := func(shard int, host string) *pod {
		e := clusterEntry{shard: shard, host: host, port: 9440}
		return &pod{name: host + "-0", entry: e, local: []clusterEntry{e}}
	}
	names := func(b *HTTPBackend) map[string]int {
		m := map[string]int{}
		for _, e := range b.ident.snapshot() {
			m[e.host] = e.shard
		}
		return m
	}
	f := newPodCH()
	b := checked(t, f)

	f.set(func() { f.pods = append(f.pods, newPod(1, "chi-x-0-2")) })
	if _, err := b.Topology(ctx); err != nil {
		t.Fatal(err)
	}
	first := []string{"chi-x-0-0", "chi-x-0-1", "chi-x-0-2"}
	if got := (*b.replicas.Load())[0]; !slices.Equal(got, first) || names(b)["chi-x-0-2"] != 1 {
		t.Fatalf("a replica added to shard 1: %v, %v", got, names(b))
	}

	// a new shard in front: every old one gets another number
	f.set(func() {
		for _, p := range f.pods {
			p.entry.shard++
			p.local[0].shard++
		}
		f.pods = append(f.pods, newPod(1, "chi-y-0-0"))
	})
	for range 2 {
		topo, err := b.Topology(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if topo.Shards != 3 || topo.Replicas[0][0] != "chi-y-0-0" {
			t.Fatalf("the sink has to see the new layout: %+v", topo)
		}
	}
	if _, err := b.replica(ctx, "chi-y-0-0-0"); err != nil {
		t.Fatal(err)
	}
	if got := *b.replicas.Load(); len(got) != 2 || !slices.Equal(got[0], first) {
		t.Errorf("replicas of the claims' layout: %v", got)
	}
	if m := names(b); m["chi-x-0-0"] != 1 || m["chi-x-0-2"] != 1 || m["chi-x-1-1"] != 2 || m["chi-y-0-0"] != -1 {
		t.Errorf("shards by host %v, want the old numbers and none for the new host", m)
	}
	if !b.shardAnswered(0, map[string]bool{"chi-x-0-0": true, "chi-x-0-1": true, "chi-x-0-2": true}) {
		t.Error("the claims' shard 1 answered")
	}
	if b.shardAnswered(0, map[string]bool{"chi-y-0-0": true}) {
		t.Error("the new shard 1 answered for the old one")
	}

	// a Check (a new start) takes the layout over
	if _, err := b.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if got := *b.replicas.Load(); len(got) != 3 || names(b)["chi-y-0-0"] != 1 || names(b)["chi-x-0-0"] != 2 {
		t.Errorf("after Check: %v, %v", got, names(b))
	}
}
