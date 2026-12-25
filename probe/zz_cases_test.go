//go:build integration

package centrifuge

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Each step: v is the version (0: none), e its epoch. op: "" publish, "sleep", "remove", "nohist" (publish without history).
type zzStep struct {
	op   string
	v    uint64
	e    string
	n    int // seconds of a sleep
	hist time.Duration
	meta time.Duration
	idem string
	dlt  bool
}

func TestZZCases(t *testing.T) {
	ctx := context.Background()
	pb := func(v uint64, e string) zzStep { return zzStep{v: v, e: e} }
	short := func(v uint64) zzStep { return zzStep{v: v, hist: 2 * time.Second} }
	meta := func(v uint64) zzStep { return zzStep{v: v, hist: 3 * time.Second, meta: 3 * time.Second} }
	sl := func(n int) zzStep { return zzStep{op: "sleep", n: n} }
	cases := []struct {
		name  string
		steps []zzStep
	}{
		{"none, none, none", []zzStep{pb(0, ""), pb(0, ""), pb(0, "")}},
		{"1, 2, 3", []zzStep{pb(1, ""), pb(2, ""), pb(3, "")}},
		{"7, 3", []zzStep{pb(7, ""), pb(3, "")}},
		{"7, 7", []zzStep{pb(7, ""), pb(7, "")}},
		{"none, 1, 2", []zzStep{pb(0, ""), pb(1, ""), pb(2, "")}},
		{"7, none, 8", []zzStep{pb(7, ""), pb(0, ""), pb(8, "")}},
		{"7, none, 7", []zzStep{pb(7, ""), pb(0, ""), pb(7, "")}},
		{"7, none, 3", []zzStep{pb(7, ""), pb(0, ""), pb(3, "")}},
		{"7, none, none, 3", []zzStep{pb(7, ""), pb(0, ""), pb(0, ""), pb(3, "")}},
		{"7, none, 1, 2, 3 (counter starts again)", []zzStep{pb(7, ""), pb(0, ""), pb(1, ""), pb(2, ""), pb(3, "")}},
		{"7, none, 1, 2, ... 8", []zzStep{pb(7, ""), pb(0, ""), pb(1, ""), pb(2, ""), pb(3, ""), pb(4, ""), pb(5, ""), pb(6, ""), pb(7, ""), pb(8, "")}},
		{"7/a, none, 3/a", []zzStep{pb(7, "a"), pb(0, ""), pb(3, "a")}},
		{"7/a, none, 3/b", []zzStep{pb(7, "a"), pb(0, ""), pb(3, "b")}},
		{"7/a, none, 3 without epoch", []zzStep{pb(7, "a"), pb(0, ""), pb(3, "")}},
		{"7/a, none/b, 3/a", []zzStep{pb(7, "a"), pb(0, "b"), pb(3, "a")}},
		{"7/a, none/b, 3/b", []zzStep{pb(7, "a"), pb(0, "b"), pb(3, "b")}},
		{"7, publish without history, 3", []zzStep{pb(7, ""), {op: "nohist"}, pb(3, "")}},
		{"7, remove history, 3", []zzStep{pb(7, ""), {op: "remove"}, pb(3, "")}},
		{"7, none, remove history, 3", []zzStep{pb(7, ""), pb(0, ""), {op: "remove"}, pb(3, "")}},
		{"7, none, history expires, 3", []zzStep{short(7), short(0), sl(5), short(3)}},
		{"7, history expires, 3", []zzStep{short(7), sl(5), short(3)}},
		{"7, none, meta expires, 3", []zzStep{meta(7), meta(0), sl(6), meta(3)}},
		{"7, 3 each 2 s for 8 s, meta TTL 3 s", []zzStep{meta(7), sl(2), meta(3), sl(2), meta(3), sl(2), meta(3), sl(2), meta(3)}},
		{"7, none, 3 each 2 s for 8 s, meta TTL 3 s", []zzStep{meta(7), meta(0), sl(2), meta(3), sl(2), meta(3), sl(2), meta(3), sl(2), meta(3)}},
		{"7, none with idempotency key twice, 3", []zzStep{pb(7, ""), {idem: "k"}, {idem: "k"}, pb(3, "")}},
		{"7, none, 3, 8, with delta", []zzStep{{v: 7, dlt: true}, {dlt: true}, {v: 3, dlt: true}, {v: 8, dlt: true}}},
	}
	node := testNode(t)
	defer func() { _ = node.Shutdown(ctx) }()
	mem := testMemoryBroker()
	defer func() { _ = mem.node.Shutdown(ctx) }()
	viaNode := testMemoryBroker()
	defer func() { _ = viaNode.node.Shutdown(ctx) }()
	brokers := []struct {
		name string
		b    Broker
		n    *Node
	}{
		{"memory", mem, nil},
		{"memory through Node.Publish", viaNode, viaNode.node},
		{"redis", newTestRedisBroker(t, node, true, false, 6379), nil},
		{"redis cluster", newTestRedisBroker(t, node, true, true, 7001), nil},
		{"valkey", newTestRedisBroker(t, node, true, false, 16379), nil},
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, c := range cases {
		for _, br := range brokers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ch, out := uuid.NewString(), []string{}
				for i, s := range c.steps {
					hist := s.hist
					if hist == 0 {
						hist = time.Minute
					}
					switch s.op {
					case "sleep":
						time.Sleep(time.Duration(s.n) * time.Second)
						continue
					case "remove":
						require.NoError(t, br.b.RemoveHistory(ctx, ch))
						continue
					}
					data := []byte(fmt.Sprintf(`{"i":%d}`, i))
					opts := PublishOptions{HistorySize: 10, HistoryTTL: hist, HistoryMetaTTL: s.meta, Version: s.v, VersionEpoch: s.e, IdempotencyKey: s.idem, UseDelta: s.dlt}
					if s.op == "nohist" {
						opts = PublishOptions{}
					}
					var res PublishResult
					var err error
					if br.n != nil {
						res, err = br.n.Publish(ch, data, func(o *PublishOptions) { *o = opts })
					} else {
						res, err = br.b.Publish(ctx, ch, data, opts)
					}
					if err != nil {
						out = append(out, "error "+err.Error())
						continue
					}
					w := "sent"
					if res.Suppressed {
						w = "dropped(" + string(res.SuppressReason) + ")"
					}
					out = append(out, w)
				}
				pubs, sp, err := br.b.History(ctx, ch, HistoryOptions{Filter: HistoryFilter{Limit: -1}})
				if err != nil {
					out = append(out, "history error "+err.Error())
				}
				mu.Lock()
				fmt.Printf("CASE\t%s\t%s\t%s | history %d, top %d\n", c.name, br.name, strings.Join(out, " "), len(pubs), sp.Offset)
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
}
