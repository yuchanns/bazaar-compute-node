package db

import "testing"

func TestMetadataKeyUnambiguous(t *testing.T) {
	if got := metadataKey(nil); got != "" {
		t.Fatalf("metadataKey(nil) = %q, want empty", got)
	}
	if got := metadataKey(map[string]string{}); got != "" {
		t.Fatalf("metadataKey({}) = %q, want empty", got)
	}

	distinctPairs := [][2]map[string]string{
		{{"a": "b\x00c=d"}, {"a": "b", "c": "d"}},
		{{"a=1": "b"}, {"a": "1=b"}},
		{{"1:a=1:b;": "x"}, {"a": "b", "c": "d"}},
		{{"a": ""}, {"": "a"}},
	}
	for _, pair := range distinctPairs {
		k1 := metadataKey(pair[0])
		k2 := metadataKey(pair[1])
		if k1 == k2 {
			t.Fatalf("metadataKey collision: %v and %v both produced %q", pair[0], pair[1], k1)
		}
	}

	kA := metadataKey(map[string]string{"tenant": "t1", "workspace": "w1", "env": "prod"})
	kB := metadataKey(map[string]string{"env": "prod", "workspace": "w1", "tenant": "t1"})
	if kA != kB {
		t.Fatalf("metadataKey order mismatch: %q != %q", kA, kB)
	}
}
