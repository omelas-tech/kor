package e2e

import (
	"context"
	"testing"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A vector query carries its limit inside find_nearest. A server that ignores
// that field sees an unlimited query and answers with the whole collection, in
// name order, as if those were the nearest documents.
func TestSDKVectorQueryIsRefusedNotIgnored(t *testing.T) {
	startKord(t)
	client := newClient(t)
	ctx := context.Background()
	coll := client.Collection("art")
	for _, id := range []string{"a", "b", "c"} {
		if _, err := coll.Doc(id).Set(ctx, map[string]any{"embedding": firestore.Vector32{1, 2}}); err != nil {
			t.Fatal(err)
		}
	}
	vq := coll.FindNearest("embedding", firestore.Vector32{1, 2}, 1, firestore.DistanceMeasureCosine, nil)
	it := vq.Documents(ctx)
	defer it.Stop()
	_, err := it.Next()
	if err == nil || err == iterator.Done || status.Code(err) != codes.Unimplemented {
		t.Fatalf("got err %v, want Unimplemented", err)
	}
}
