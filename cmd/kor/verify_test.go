package main

import (
	"math"
	"testing"

	"cloud.google.com/go/firestore"
)

// Vector fields are slices, so comparing them with == panicked (widget_updates).
func TestEqualDataVectors(t *testing.T) {
	doc := func(v any) map[string]any { return map[string]any{"embedding": v, "n": int64(1)} }
	cases := []struct {
		name string
		a, b any
		want bool
	}{
		{"vector64 equal", firestore.Vector64{1, 2.5, math.NaN()}, firestore.Vector64{1, 2.5, math.NaN()}, true},
		{"vector64 differs", firestore.Vector64{1, 2.5}, firestore.Vector64{1, 2.6}, false},
		{"vector64 length", firestore.Vector64{1}, firestore.Vector64{1, 2}, false},
		{"vector32 equal", firestore.Vector32{1, 2}, firestore.Vector32{1, 2}, true},
		{"vector vs array", firestore.Vector64{1, 2}, []any{1.0, 2.0}, false},
		{"unknown slice type", []string{"a"}, []string{"a"}, true},
	}
	for _, c := range cases {
		if got := equalData(doc(c.a), doc(c.b)); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
