package centrifuge

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/redis/rueidis"
)

// Throw-away proof: the Sentinel address example in the RedisShardConfig.Address
// doc comment should parse to master "mymaster" and all three Sentinel addresses.
func TestDocsSentinelAddressExample(t *testing.T) {
	src, err := os.ReadFile("redis_shard.go")
	if err != nil {
		t.Fatal(err)
	}
	var example string
	for _, line := range strings.Split(string(src), "\n") {
		if i := strings.Index(line, "- redis+sentinel://"); i >= 0 {
			example = strings.TrimSpace(line[i+2:])
			break
		}
	}
	if example == "" {
		t.Fatal("no redis+sentinel example in redis_shard.go")
	}
	address := strings.NewReplacer(
		"[[[user]:password]@]", "",
		"host2:port2", "127.0.0.1:26380",
		"host3:port3", "127.0.0.1:26381",
		"host:port", "127.0.0.1:26379",
	).Replace(example)
	t.Logf("documented example: %s", example)
	t.Logf("parsed address:     %s", address)

	opts, err := optionsFromAddress(address, rueidis.ClientOption{})
	if err != nil {
		t.Fatal(err)
	}
	if got := opts.ClientOption.Sentinel.MasterSet; got != "mymaster" {
		t.Errorf("sentinel master name: got %q, want %q", got, "mymaster")
	}
	for _, want := range []string{"127.0.0.1:26379", "127.0.0.1:26380", "127.0.0.1:26381"} {
		if !slices.Contains(opts.ClientOption.InitAddress, want) {
			t.Errorf("sentinel address %s missing from %v", want, opts.ClientOption.InitAddress)
		}
	}
}
