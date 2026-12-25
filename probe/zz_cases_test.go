//go:build integration

package centrifuge

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var zzMu sync.Mutex
var zzOut strings.Builder

func zz(group, name, side, format string, args ...any) {
	zzMu.Lock()
	defer zzMu.Unlock()
	fmt.Fprintf(&zzOut, "CASE|%s|%s|%s|%s\n", group, name, side, fmt.Sprintf(format, args...))
}

type zzSide struct {
	name string
	make func(t *testing.T) *Node
}

func zzRedis(streams, cluster bool, port int, partitions int, skip bool) func(t *testing.T) *Node {
	return func(t *testing.T) *Node {
		n := testNode(t)
		conf := testSingleRedisConf(port)
		if cluster {
			conf = RedisShardConfig{IOTimeout: 10 * time.Second}
			for i := range 3 {
				conf.ClusterAddresses = append(conf.ClusterAddresses, fmt.Sprintf("127.0.0.1:%d", port+i))
			}
		}
		s, err := NewRedisShard(n, conf)
		require.NoError(t, err)
		b, err := NewRedisBroker(n, RedisBrokerConfig{
			Prefix: getUniquePrefix(), Shards: []*RedisShard{s}, UseLists: !streams,
			NumShardedPubSubPartitions: partitions, SkipPubSub: skip,
		})
		require.NoError(t, err)
		closeReplaced(n.broker)
		n.SetBroker(b)
		require.NoError(t, n.Run())
		t.Cleanup(func() { stopRedisBroker(b); _ = n.Shutdown(context.Background()) })
		return n
	}
}

var zzStreamSides = []zzSide{
	{"0-memory", func(t *testing.T) *Node {
		n := testNode(t)
		require.NoError(t, n.Run())
		t.Cleanup(func() { _ = n.Shutdown(context.Background()) })
		return n
	}},
	{"1-redis", zzRedis(true, false, 6379, 0, false)},
	{"2-valkey", zzRedis(true, false, 16379, 0, false)},
	{"3-redis-lists", zzRedis(false, false, 6379, 0, false)},
	{"4-cluster", zzRedis(true, true, 7001, 0, false)},
	{"5-cluster-sharded-pubsub", zzRedis(true, true, 7001, 4, false)},
	{"6-redis-skip-pubsub", zzRedis(true, false, 6379, 0, true)},
}

func zzRes(r PublishResult, err error) string {
	if err != nil {
		return "error(" + err.Error() + ")"
	}
	s := "sent"
	if r.Suppressed {
		s = "suppressed(" + string(r.SuppressReason) + ")"
	}
	return fmt.Sprintf("%s@%d", s, r.Offset)
}

func zzPubs(pubs []*Publication) string {
	out := []string{}
	for _, p := range pubs {
		out = append(out, string(p.Data))
	}
	return "[" + strings.Join(out, " ") + "]"
}

// TestZZCases prints one line per case and broker.
func TestZZCases(t *testing.T) {
	t.Cleanup(func() { require.NoError(t, os.WriteFile("cases.txt", []byte(zzOut.String()), 0o644)) })
	for _, side := range zzStreamSides {
		t.Run("stream/"+side.name, func(t *testing.T) {
			t.Parallel()
			zzStream(t, side.name, side.make(t))
		})
	}
	for _, name := range []string{"0-memory", "1-redis", "4-cluster"} {
		t.Run("map/"+name, func(t *testing.T) {
			t.Parallel()
			zzMap(t, name)
		})
	}
	for _, name := range []string{"0-memory", "1-redis"} {
		t.Run("presence/"+name, func(t *testing.T) {
			t.Parallel()
			zzPresence(t, name)
		})
	}
}

func zzStream(t *testing.T, side string, n *Node) {
	hist := WithHistory(10, time.Minute)
	type step struct {
		ch   string
		opts []PublishOption
		wait time.Duration
	}
	key := func(k string) PublishOption { return WithIdempotencyKey(k) }
	seqs := []struct {
		name  string
		steps []step
	}{
		{"no key, no history, twice", []step{{"a", nil, 0}, {"a", nil, 0}}},
		{"key, no history, twice", []step{{"a", []PublishOption{key("k")}, 0}, {"a", []PublishOption{key("k")}, 0}}},
		{"key, no history, three times", []step{{"a", []PublishOption{key("k")}, 0}, {"a", []PublishOption{key("k")}, 0}, {"a", []PublishOption{key("k")}, 0}}},
		{"two keys, no history", []step{{"a", []PublishOption{key("k")}, 0}, {"a", []PublishOption{key("l")}, 0}}},
		{"one key, two channels, no history", []step{{"a", []PublishOption{key("k")}, 0}, {"b", []PublishOption{key("k")}, 0}}},
		{"key, no history, result TTL 1s, again after 3s", []step{{"a", []PublishOption{key("k"), WithIdempotentResultTTL(time.Second)}, 0}, {"a", []PublishOption{key("k")}, 3 * time.Second}}},
		{"key, no history, delta, twice", []step{{"a", []PublishOption{key("k"), WithDelta(true)}, 0}, {"a", []PublishOption{key("k"), WithDelta(true)}, 0}}},
		{"key, history size 0, twice", []step{{"a", []PublishOption{key("k"), WithHistory(0, time.Minute)}, 0}, {"a", []PublishOption{key("k"), WithHistory(0, time.Minute)}, 0}}},
		{"key, history TTL 0, twice", []step{{"a", []PublishOption{key("k"), WithHistory(10, 0)}, 0}, {"a", []PublishOption{key("k"), WithHistory(10, 0)}, 0}}},
		{"key, version 5 twice, no history", []step{{"a", []PublishOption{key("k"), WithVersion(5, "")}, 0}, {"a", []PublishOption{key("l"), WithVersion(5, "")}, 0}}},
		{"key, history, twice", []step{{"a", []PublishOption{key("k"), hist}, 0}, {"a", []PublishOption{key("k"), hist}, 0}}},
		{"key with history, then without", []step{{"a", []PublishOption{key("k"), hist}, 0}, {"a", []PublishOption{key("k")}, 0}}},
		{"key without history, then with", []step{{"a", []PublishOption{key("k")}, 0}, {"a", []PublishOption{key("k"), hist}, 0}}},
		{"version 2, 1, 2, 3", []step{{"a", []PublishOption{hist, WithVersion(2, "")}, 0}, {"a", []PublishOption{hist, WithVersion(1, "")}, 0}, {"a", []PublishOption{hist, WithVersion(2, "")}, 0}, {"a", []PublishOption{hist, WithVersion(3, "")}, 0}}},
		{"version 2/x, 1/y, 1/x", []step{{"a", []PublishOption{hist, WithVersion(2, "x")}, 0}, {"a", []PublishOption{hist, WithVersion(1, "y")}, 0}, {"a", []PublishOption{hist, WithVersion(1, "x")}, 0}}},
		{"version 2, 1 with key, 3 with the same key", []step{{"a", []PublishOption{hist, WithVersion(2, "")}, 0}, {"a", []PublishOption{hist, key("k"), WithVersion(1, "")}, 0}, {"a", []PublishOption{hist, key("k"), WithVersion(3, "")}, 0}}},
	}
	for i, s := range seqs {
		var out []string
		for _, st := range s.steps {
			time.Sleep(st.wait)
			out = append(out, zzRes(n.Publish(fmt.Sprintf("s%d.%s", i, st.ch), []byte(`{}`), st.opts...)))
		}
		zz("publish", s.name, side, "%s", strings.Join(out, ", "))
	}

	var sent, suppressed, failed atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			res, err := n.Publish("many", []byte(`{}`), key("k"))
			switch {
			case err != nil:
				failed.Add(1)
			case res.Suppressed:
				suppressed.Add(1)
			default:
				sent.Add(1)
			}
		})
	}
	wg.Wait()
	zz("publish", "20 at once, one key, no history", side, "sent %d, suppressed %d, failed %d", sent.Load(), suppressed.Load(), failed.Load())

	// History reads.
	for i := 1; i <= 7; i++ {
		_, err := n.Publish("h", []byte(fmt.Sprint(i)), WithHistory(5, time.Minute), WithDelta(i%2 == 0))
		require.NoError(t, err)
	}
	top, err := n.History("h", WithLimit(0))
	require.NoError(t, err)
	for _, rev := range []bool{false, true} {
		for _, limit := range []int{0, 2, -1} {
			for since := -1; since <= 10; since++ {
				opts := []HistoryOption{WithReverse(rev), WithLimit(limit)}
				if since >= 0 {
					opts = append(opts, WithSince(&StreamPosition{Offset: uint64(since), Epoch: top.Epoch}))
				}
				res, err := n.History("h", opts...)
				name := fmt.Sprintf("1-7 with size 5, reverse %t, limit %d, since %d", rev, limit, since)
				zz("history", name, side, "%s top %d err %v", zzPubs(res.Publications), res.Offset, err)
			}
		}
	}
	require.NoError(t, n.RemoveHistory("h"))
	res, err := n.History("h", WithLimit(-1))
	zz("history", "removed", side, "%s top %d same epoch %t err %v", zzPubs(res.Publications), res.Offset, res.Epoch == top.Epoch, err)
	pr, err := n.Publish("h", []byte("8"), WithHistory(5, time.Minute))
	zz("history", "removed, then one more", side, "%s same epoch %t", zzRes(pr, err), pr.Epoch == top.Epoch)

	// cf-MV2: one version again and again, longer than the TTL.
	repeat := func(ch string, opts ...PublishOption) string {
		var out []string
		for i := range 5 {
			if i > 0 {
				time.Sleep(1500 * time.Millisecond)
			}
			r, err := n.Publish(ch, []byte("v"), append(opts, WithVersion(7, ""))...)
			require.NoError(t, err)
			h, err := n.History(ch, WithLimit(-1))
			require.NoError(t, err)
			out = append(out, fmt.Sprintf("%s in history %d", strings.Split(zzRes(r, nil), "@")[0], len(h.Publications)))
		}
		return strings.Join(out, ", ")
	}
	zz("ttl", "version 7 each 1.5 s, history TTL 3 s, default meta TTL", side, "%s", repeat("t1", WithHistory(5, 3*time.Second)))
}

func zzMap(t *testing.T, side string) {
	n, err := New(Config{})
	require.NoError(t, err)
	size := 100
	n.config.Map.GetMapChannelOptions = func(ch string) MapChannelOptions {
		o := MapChannelOptions{Mode: MapModeRecoverable, StreamSize: size, StreamTTL: time.Minute, KeyTTL: time.Minute}
		if strings.HasPrefix(ch, "persistent") {
			o = MapChannelOptions{Mode: MapModePersistent, StreamSize: size, StreamTTL: time.Minute}
		}
		return o
	}
	var b MapBroker
	switch side {
	case "0-memory":
		b = newTestMemoryMapBroker(t, n)
	default:
		b = redisMapBrokerFactory{variant: mapBrokerVariant{UseCluster: side == "4-cluster"}}.make(t, n)
	}
	n.config.Map.GetMapBroker = func(string) (MapBroker, bool) { return b, true }
	ctx := context.Background()
	for _, mode := range []string{"recoverable", "persistent"} {
		ch := randomChannel(mode)
		for i := 1; i <= 5; i++ {
			_, err := n.MapPublish(ctx, ch, fmt.Sprintf("k%d", i), MapPublishOptions{Data: []byte(fmt.Sprint(i))})
			require.NoError(t, err)
		}
		pos, err := n.MapStreamRead(ctx, ch, MapReadStreamOptions{})
		require.NoError(t, err)
		epoch := pos.Position.Epoch
		read := func(since int, epoch string, limit int, rev bool) (MapStreamResult, error) {
			f := StreamFilter{Limit: limit, Reverse: rev}
			if since >= 0 {
				f.Since = &StreamPosition{Offset: uint64(since), Epoch: epoch}
			}
			return n.MapStreamRead(ctx, ch, MapReadStreamOptions{Filter: f})
		}
		for _, rev := range []bool{false, true} {
			for _, limit := range []int{0, 1, 2, -1} {
				for since := -1; since <= 8; since++ {
					res, err := read(since, epoch, limit, rev)
					zz("map-read", fmt.Sprintf("%s 1-5, reverse %t, limit %d, since %d", mode, rev, limit, since), side,
						"%s top %d err %v", zzPubs(res.Publications), res.Position.Offset, err)
				}
			}
			for _, e := range []string{"", "other"} {
				res, err := read(1, e, -1, rev)
				zz("map-read", fmt.Sprintf("%s 1-5, reverse %t, limit -1, since 1 with epoch %q", mode, rev, e), side,
					"%s err %v", zzPubs(res.Publications), err)
			}
		}
		// All of the stream backwards, page by page, as an application does it.
		for _, limit := range []int{1, 2, 3, 5, 10} {
			since, pages, got := -1, 0, []string{}
			for pages < 12 {
				res, err := read(since, epoch, limit, true)
				require.NoError(t, err)
				if len(res.Publications) == 0 {
					break
				}
				pages++
				got = append(got, zzPubs(res.Publications))
				since = int(res.Publications[len(res.Publications)-1].Offset)
			}
			end := "ends"
			if pages == 12 {
				end = "stopped by the test after 12 pages"
			}
			zz("map-pages", fmt.Sprintf("%s 1-5 backwards, limit %d", mode, limit), side, "%s, %s", strings.Join(got, " "), end)
		}
		one := randomChannel(mode)
		_, err = n.MapPublish(ctx, one, "k", MapPublishOptions{Data: []byte("1")})
		require.NoError(t, err)
		res, err := n.MapStreamRead(ctx, one, MapReadStreamOptions{Filter: StreamFilter{Limit: -1, Reverse: true, Since: &StreamPosition{Offset: 1}}})
		zz("map-read", mode+" one publication, reverse, since 1", side, "%s top %d err %v", zzPubs(res.Publications), res.Position.Offset, err)
		empty := randomChannel(mode)
		res, err = n.MapStreamRead(ctx, empty, MapReadStreamOptions{Filter: StreamFilter{Limit: -1, Reverse: true, Since: &StreamPosition{Offset: 1}}})
		zz("map-read", mode+" empty, reverse, since 1", side, "%s top %d err %v", zzPubs(res.Publications), res.Position.Offset, err)

		rm, err := n.MapRemove(ctx, ch, "k5", MapRemoveOptions{IdempotencyKey: "r"})
		rm2, err2 := n.MapRemove(ctx, ch, "k5", MapRemoveOptions{IdempotencyKey: "r"})
		rm3, err3 := n.MapRemove(ctx, ch, "k5", MapRemoveOptions{})
		zz("map-write", mode+" remove with a key, again, without a key", side, "%t %v, %t %s %v, %t %s %v",
			rm.Suppressed, err, rm2.Suppressed, rm2.SuppressReason, err2, rm3.Suppressed, rm3.SuppressReason, err3)
	}
}

func zzPresence(t *testing.T, side string) {
	n := testNode(t)
	if side != "0-memory" {
		pm := newTestRedisPresenceManager(t, n, false, false, false, 6379, func(c *RedisPresenceManagerConfig) {
			c.OrderedPresence = func(string) bool { return true }
		})
		t.Cleanup(func() { stopRedisPresenceManager(pm) })
	} else {
		pm, err := NewMemoryPresenceManager(n, MemoryPresenceManagerConfig{OrderedPresence: func(string) bool { return true }})
		require.NoError(t, err)
		n.SetPresenceManager(pm)
		require.NoError(t, n.Run())
	}
	t.Cleanup(func() { _ = n.Shutdown(context.Background()) })
	pm := n.presenceManager
	ctx := context.Background()
	info := func(i int) *ClientInfo {
		return &ClientInfo{ClientID: fmt.Sprintf("c%d", i), UserID: fmt.Sprintf("u%d", i%2)}
	}
	for i := 1; i <= 5; i++ {
		res, err := pm.AddPresence(ctx, "p", info(i), AddPresenceOptions{EmitJoin: true})
		zz("presence", fmt.Sprintf("add c%d", i), side, "joined %t time %t err %v", res.Joined, res.JoinedAt > 0, err)
		time.Sleep(5 * time.Millisecond)
	}
	res, err := pm.AddPresence(ctx, "p", info(1), AddPresenceOptions{EmitJoin: true})
	zz("presence", "add c1 again", side, "joined %t time %t err %v", res.Joined, res.JoinedAt > 0, err)
	st, err := pm.PresenceStats(ctx, "p")
	zz("presence", "stats", side, "%+v err %v", st, err)
	for _, rev := range []bool{false, true} {
		for _, limit := range []int{-1, 0, 1, 2, 5, 6} {
			var out []string
			cursor := ""
			for range 8 {
				r, err := pm.Presence(ctx, "p", PresenceOptions{Ordered: true, Reverse: rev, Limit: limit, Cursor: cursor})
				require.NoError(t, err)
				ids := ""
				for _, it := range r.Items {
					ids += it.Info.ClientID
				}
				out = append(out, ids)
				if cursor = r.Cursor; cursor == "" {
					break
				}
			}
			zz("presence", fmt.Sprintf("ordered pages, reverse %t, limit %d", rev, limit), side, "%s", strings.Join(out, " "))
		}
	}
	_, err = pm.Presence(ctx, "p", PresenceOptions{Limit: 1, Cursor: "o:1:c1"})
	zz("presence", "cursor of an ordered read in an unordered one", side, "err %v", err)
	for range 2 {
		r, err := pm.RemovePresence(ctx, "p", info(1), RemovePresenceOptions{EmitLeave: true})
		zz("presence", fmt.Sprintf("remove c1, left %t", r.Left), side, "err %v", err)
	}
	st, err = pm.PresenceStats(ctx, "none")
	zz("presence", "stats of an empty channel", side, "%+v err %v", st, err)
}
