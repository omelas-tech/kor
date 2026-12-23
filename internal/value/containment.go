package value

import (
	"encoding/json"
	"errors"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
)

// errVectorProbe means the operand holds a vector, whose components may live
// outside the JSON. A probe would miss those documents.
var errVectorProbe = errors.New("value: vectors cannot be probed by containment")

// ContainmentJSON builds a jsonb containment probe (for `data @> $1`) that
// matches documents whose field at path equals v. Nested paths wrap in the
// map tag at each level: path a.b -> {"a":{"m":{"b":<tagged v>}}}. It fails for
// an operand that SplitFields would take a vector out of.
func ContainmentJSON(path FieldPath, v *pb.Value) ([]byte, error) {
	var sp splitter
	tagged, err := encode(v, &sp)
	if err != nil {
		return nil, err
	}
	if len(sp.vecs) > 0 {
		return nil, errVectorProbe
	}
	return json.Marshal(nestPath(path, tagged))
}

// ArrayContainmentJSON builds a probe matching documents whose ARRAY field at
// path contains element el: path tags -> {"tags":{"a":[<tagged el>]}}.
// jsonb containment on arrays is "contains these elements".
func ArrayContainmentJSON(path FieldPath, el *pb.Value) ([]byte, error) {
	tagged, err := encode(el, nil)
	if err != nil {
		return nil, err
	}
	return json.Marshal(nestPath(path, map[string]any{"a": []any{tagged}}))
}

func nestPath(path FieldPath, leaf any) any {
	node := leaf
	for i := len(path) - 1; i >= 0; i-- {
		wrapped := map[string]any{path[i]: node}
		if i > 0 {
			node = map[string]any{"m": wrapped}
		} else {
			node = wrapped
		}
	}
	return node
}
