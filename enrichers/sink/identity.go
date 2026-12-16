package sink

// Replica identity. The Backend interface speaks system.clusters host_name (Topology.Replicas, Answered,
// PartHit.Replica, PartOrigin.Host, the hosts given to PartOrigins and PartRows). ClickHouse's hostName()
// is another name: under Kubernetes it is the pod name while remote_servers names the Service. Each replica
// is asked which system.clusters entry is itself (is_local), and every hostName() is translated here, in
// the HTTP backend.

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// identityRetry: an on-demand re-read of the identity map happens at most this often (shared by all callers).
const identityRetry = 10 * time.Second

// clusterEntry is one system.clusters row of the cluster.
type clusterEntry struct {
	shard int
	host  string // host_name
	port  int
}

type identityState struct {
	mu sync.RWMutex
	// byHostName: hostName() -> the replica's own entry. nil until the first successful read (Check):
	// until then names pass through unchanged. A read replaces the map, it is never modified.
	byHostName map[string]clusterEntry
	// unknown: hostName()s a re-read did not explain, since the last successful read.
	unknown map[string]error

	resolveMu sync.Mutex // serializes the reads; guards last
	last      time.Time  // last on-demand re-read
}

func (s *identityState) snapshot() map[string]clusterEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.byHostName
}

func entryNames(entries []clusterEntry) string {
	n := make([]string, len(entries))
	for i, e := range entries {
		n[i] = e.host
	}
	return strings.Join(n, ", ")
}

// readCluster reads the initiator's system.clusters rows of the cluster.
func (b *HTTPBackend) readCluster(ctx context.Context, cluster string) ([]clusterEntry, []int, error) {
	rows, _, err := b.selectJSON(ctx, "SELECT shard_num, shard_weight, replica_num, host_name, port FROM system.clusters WHERE cluster = "+sqlStr(cluster)+" ORDER BY shard_num, replica_num", url.Values{}, b.cfg.LookupTimeout)
	if err != nil {
		return nil, nil, fmt.Errorf("sink: reading system.clusters as %s: %w", b.cfg.User, err)
	}
	if len(rows) == 0 {
		return nil, nil, fmt.Errorf("sink: cluster %q not found in system.clusters", cluster)
	}
	entries := make([]clusterEntry, len(rows))
	weights := make([]int, len(rows))
	for i, r := range rows {
		entries[i] = clusterEntry{shard: int(jint(r, "shard_num")), host: jstr(r, "host_name"), port: int(jint(r, "port"))}
		weights[i] = int(jint(r, "shard_weight"))
	}
	return entries, weights, nil
}

// loadIdentity asks every replica which of the entries it is and stores the map. A replica that does not
// answer stays unmapped (or keeps what an earlier read learnt, while that entry exists and nobody else
// claims it). A replica that answers and cannot be placed exactly is an IdentityError: nothing is stored.
// otherLayout: the hosts keep the shard numbers that the claims know them by (placeHost).
// The caller holds ident.resolveMu.
func (b *HTTPBackend) loadIdentity(ctx context.Context, cluster string, entries []clusterEntry, otherLayout bool) error {
	c := sqlStr(cluster)
	// the second SELECT is a marker row: a replica that answers without an is_local entry is not a silent one
	sql := fmt.Sprintf(`SELECT h, shard_num, host_name, port FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, shard_num, host_name, port FROM system.clusters WHERE cluster = %s AND is_local `+
		`UNION ALL SELECT hostName() AS h, toUInt32(0) AS shard_num, '' AS host_name, toUInt16(0) AS port))`, c, c)
	rows, _, err := b.selectJSON(ctx, sql, b.lookupParams(sql), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return fmt.Errorf("sink: asking the replicas of cluster %s for their identity: %w", cluster, err)
	}
	markers := map[string]int{}
	local := map[string][]clusterEntry{}
	for _, r := range rows {
		h := jstr(r, "h")
		if h == "" {
			continue // hostName() is never empty: not a replica's row
		}
		if sh := int(jint(r, "shard_num")); sh == 0 {
			markers[h]++
		} else {
			local[h] = append(local[h], clusterEntry{shard: sh, host: jstr(r, "host_name"), port: int(jint(r, "port"))})
		}
	}
	answered := make([]string, 0, len(markers))
	for h := range markers {
		answered = append(answered, h)
	}
	sort.Strings(answered)
	known, placed := map[clusterEntry]bool{}, map[clusterEntry]bool{}
	for _, e := range entries {
		known[e] = true
		if otherLayout {
			e.shard = b.placeHost(e.host)
		}
		placed[e] = true
	}
	next := map[string]clusterEntry{}
	claimed := map[string]string{} // host_name -> hostName()
	for _, h := range answered {
		l := local[h]
		fail := func(format string, a ...any) error {
			return &IdentityError{HostName: h, Detail: fmt.Sprintf(format, a...)}
		}
		switch {
		case len(l) == 0:
			return fail("replica with hostName() %s has no is_local entry in system.clusters for cluster %s (entries: %s): the sink cannot tell which replica it is", h, cluster, entryNames(entries))
		case len(l) > 1:
			return fail("replica with hostName() %s has %d is_local entries in system.clusters for cluster %s (%s): the sink cannot tell which replica it is", h, len(l), cluster, entryNames(l))
		case markers[h] > 1:
			return fail("%d replicas of cluster %s report the same hostName() %s (system.clusters entries: %s): the sink cannot tell them apart", markers[h], cluster, h, entryNames(entries))
		case !known[l[0]]:
			return fail("replica with hostName() %s says it is %s (shard %d, port %d), which is not in the system.clusters entries of cluster %s read through the sink's URL (%s)", h, l[0].host, l[0].shard, l[0].port, cluster, entryNames(entries))
		}
		if other, ok := claimed[l[0].host]; ok {
			return fail("replicas with hostName() %s and %s both say they are %s in cluster %s", other, h, l[0].host, cluster)
		}
		claimed[l[0].host] = h
		e := l[0]
		if otherLayout {
			e.shard = b.placeHost(e.host)
		}
		next[h] = e
	}
	s := &b.ident
	s.mu.Lock()
	defer s.mu.Unlock()
	for h, e := range s.byHostName {
		if _, ok := next[h]; !ok && markers[h] == 0 && placed[e] && claimed[e.host] == "" {
			next[h] = e
		}
	}
	s.byHostName = next
	s.unknown = map[string]error{}
	return nil
}

// reloadIdentity re-reads the map on demand, at most once per identityRetry. done is false when throttled.
// The caller holds ident.resolveMu.
func (b *HTTPBackend) reloadIdentity(ctx context.Context) (done bool, err error) {
	if !b.ident.last.IsZero() && time.Since(b.ident.last) < identityRetry {
		return false, nil
	}
	b.ident.last = time.Now()
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return true, err
	}
	entries, weights, err := b.readCluster(ctx, cluster)
	if err != nil {
		return true, err
	}
	return true, b.loadIdentity(ctx, cluster, entries, b.otherLayout(topologyOf(entries, weights)))
}

// replica translates a hostName() a query returned to the replica's entry. An unknown one (a replica that
// was down at the last read, a new pod) makes the map be re-read; still unknown is an IdentityError. It is
// never taken for another replica. Before the first read the name passes through (shard 0: unknown).
func (b *HTTPBackend) replica(ctx context.Context, hostName string) (clusterEntry, error) {
	m := b.ident.snapshot()
	if m == nil {
		return clusterEntry{host: hostName}, nil
	}
	if e, ok := m[hostName]; ok {
		return e, nil
	}
	b.ident.resolveMu.Lock()
	defer b.ident.resolveMu.Unlock()
	if e, ok := b.ident.snapshot()[hostName]; ok { // read while we waited
		return e, nil
	}
	done, err := b.reloadIdentity(ctx)
	if err != nil {
		return clusterEntry{}, err
	}
	if e, ok := b.ident.snapshot()[hostName]; ok {
		return e, nil
	}
	b.ident.mu.Lock()
	defer b.ident.mu.Unlock()
	if !done {
		if err := b.ident.unknown[hostName]; err != nil {
			return clusterEntry{}, err
		}
		// no read has been tried for this name yet: not (yet) a configuration error
		return clusterEntry{}, fmt.Errorf("sink: hostName() %s is not in the replica identity map, which was re-read less than %s ago: retrying", hostName, identityRetry)
	}
	err = &IdentityError{HostName: hostName, Detail: fmt.Sprintf("a query answered with hostName() %s, which no replica reports as its identity: the sink cannot tell which replica it is", hostName)}
	b.ident.unknown[hostName] = err
	return clusterEntry{}, err
}

// hostNames translates system.clusters host names to hostName() values, for filters sent to ClickHouse.
// omitted lists the names whose hostName() is not known (the replica has not answered an identity read).
func (b *HTTPBackend) hostNames(ctx context.Context, hosts []string) (out []string, omitted map[string]bool, err error) {
	translate := func(m map[string]clusterEntry) {
		inv := make(map[string]string, len(m))
		for hn, e := range m {
			inv[e.host] = hn
		}
		out, omitted = nil, map[string]bool{}
		for _, h := range hosts {
			if hn, ok := inv[h]; ok {
				out = append(out, hn)
			} else {
				omitted[h] = true
			}
		}
	}
	m := b.ident.snapshot()
	if m == nil {
		return hosts, nil, nil
	}
	if translate(m); len(omitted) == 0 {
		return out, omitted, nil
	}
	// the replica may be back since the last read
	b.ident.resolveMu.Lock()
	defer b.ident.resolveMu.Unlock()
	if _, err := b.reloadIdentity(ctx); err != nil {
		return nil, nil, err
	}
	translate(b.ident.snapshot())
	return out, omitted, nil
}
