package foundationdb

import (
	"net/url"
	"testing"
)

func TestBinding(t *testing.T) {
	for _, raw := range []string{
		"fdb://tasks?cluster_file=a", "fdb://tasks?source=id", "fdb://tasks?shards=2",
		"fdb://tasks?source=id&shards=0", "fdb://tasks?source=id&shards=257",
		"fdb://tasks?source=id&shards=2&shards=3", "fdb://tasks?source=id&shards=2&cluster_flie=x",
		"fdb://tasks:45?source=id&shards=2", "fdb://user@tasks?source=id&shards=2",
		"fdb://tasks/foo?source=id&shards=2", "fdb://tasks?source=id&shards=2#other",
		"fdb://?source=id&shards=2", "fdb://tasks?source=id&shards=2&cluster_file=%xx",
	} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := (Driver{}).ParseURL(u); err == nil {
			t.Error(raw)
		}
	}
	u, _ := url.Parse("fdb://tasks?cluster_file=%2Ftmp%2Ftest.cluster&source=id&shards=2")
	if _, err := (Driver{}).ParseURL(u); err != nil {
		t.Fatal(err)
	}
}
