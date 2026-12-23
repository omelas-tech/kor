package value

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
)

// VectorField is a vector held outside its document's JSON.
type VectorField struct {
	Path string // field path, quoted as Firestore writes it
	Data []byte // see PackVector
}

// splitter collects the vectors met while encoding a document. A nil splitter
// means vectors are encoded inline, which is how array elements are handled.
type splitter struct {
	path FieldPath
	vecs []VectorField
}

// SplitFields encodes a document's fields like MarshalFields, except that
// vectors reachable through maps are returned separately and leave {"v": i}, an
// index into the returned slice, in the JSON.
func SplitFields(fields map[string]*pb.Value) ([]byte, []VectorField, error) {
	var sp splitter
	obj, err := encodeMapPayload(fields, &sp)
	if err != nil {
		return nil, nil, err
	}
	data, err := json.Marshal(obj)
	return data, sp.vecs, err
}

// JoinFields is the inverse of SplitFields. It also reads documents whose
// vectors are inline.
func JoinFields(data []byte, vecs [][]byte) (map[string]*pb.Value, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("value: bad document data: %w", err)
	}
	return decodeMapPayload(raw, vecs)
}

// PackVector encodes a vector value as one byte holding the component width
// (4 or 8) followed by little-endian floats. It uses float32 only when every
// component survives the round trip bit for bit, which is always the case for
// vectors that were float32 before an SDK widened them. ok is false when v is
// not a vector of doubles; such a value has to stay in the JSON.
func PackVector(v *pb.Value) (data []byte, ok bool) {
	m := v.GetMapValue()
	if m == nil || len(m.GetFields()) != 2 || !isVector(m) {
		return nil, false
	}
	elems := m.GetFields()["value"].GetArrayValue().GetValues()
	if len(elems) == 0 {
		return nil, false
	}
	narrow := true
	for _, el := range elems {
		d, isDouble := el.GetValueType().(*pb.Value_DoubleValue)
		if !isDouble {
			return nil, false
		}
		x := d.DoubleValue
		narrow = narrow && math.Float64bits(float64(float32(x))) == math.Float64bits(x)
	}
	if narrow {
		data = append(make([]byte, 0, 1+4*len(elems)), 4)
		for _, el := range elems {
			data = binary.LittleEndian.AppendUint32(data, math.Float32bits(float32(el.GetDoubleValue())))
		}
		return data, true
	}
	data = append(make([]byte, 0, 1+8*len(elems)), 8)
	for _, el := range elems {
		data = binary.LittleEndian.AppendUint64(data, math.Float64bits(el.GetDoubleValue()))
	}
	return data, true
}

// MaxVectorDim is Firestore's limit on the dimensions of a vector.
const MaxVectorDim = 2048

// Vector returns the components of a vector value.
func Vector(v *pb.Value) ([]float64, bool) {
	m := v.GetMapValue()
	if m == nil || !isVector(m) {
		return nil, false
	}
	elems := m.GetFields()["value"].GetArrayValue().GetValues()
	out := make([]float64, len(elems))
	for i, el := range elems {
		d, ok := el.GetValueType().(*pb.Value_DoubleValue)
		if !ok {
			return nil, false
		}
		out[i] = d.DoubleValue
	}
	return out, len(out) > 0
}

// CheckVector applies Firestore's rules for a vector value. The messages are
// Firestore's own.
func CheckVector(v *pb.Value) error {
	m := v.GetMapValue()
	if m == nil || !isVector(m) {
		return errors.New("Query Value must be of type vector.")
	}
	if len(m.GetFields()) != 2 {
		return errors.New("Vector value map has extraneous entries.")
	}
	arr, ok := m.GetFields()["value"].GetValueType().(*pb.Value_ArrayValue)
	if !ok {
		return errors.New("Vector value must be an array.")
	}
	elems := arr.ArrayValue.GetValues()
	if len(elems) == 0 {
		return errors.New("Cannot have a zero length vector.")
	}
	if len(elems) > MaxVectorDim {
		return fmt.Errorf("Vectors must be at most %d dimensions.", MaxVectorDim)
	}
	for _, el := range elems {
		d, ok := el.GetValueType().(*pb.Value_DoubleValue)
		if !ok {
			return errors.New("Vector must only contain values of type 'double'")
		}
		if math.IsNaN(d.DoubleValue) {
			return errors.New("Vector cannot contain NaN values.")
		}
	}
	return nil
}

// CheckVectors applies CheckVector to every vector in a document.
func CheckVectors(fields map[string]*pb.Value) error {
	for k, v := range fields {
		if err := checkVectorsIn(v); err != nil {
			return fmt.Errorf("field %q: %w", k, err)
		}
	}
	return nil
}

func checkVectorsIn(v *pb.Value) error {
	switch t := v.GetValueType().(type) {
	case *pb.Value_MapValue:
		if isVector(t.MapValue) {
			return CheckVector(v)
		}
		for _, f := range t.MapValue.GetFields() {
			if err := checkVectorsIn(f); err != nil {
				return err
			}
		}
	case *pb.Value_ArrayValue:
		for _, el := range t.ArrayValue.GetValues() {
			if err := checkVectorsIn(el); err != nil {
				return err
			}
		}
	}
	return nil
}

// VectorComponents decodes the output of PackVector.
func VectorComponents(data []byte) ([]float64, error) {
	if len(data) < 2 || (data[0] != 4 && data[0] != 8) || (len(data)-1)%int(data[0]) != 0 {
		return nil, fmt.Errorf("value: bad packed vector of %d bytes", len(data))
	}
	width, body := int(data[0]), data[1:]
	out := make([]float64, len(body)/width)
	for i := range out {
		if width == 4 {
			out[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(body[4*i:])))
		} else {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(body[8*i:]))
		}
	}
	return out, nil
}

func unpackVector(data []byte) (*pb.Value, error) {
	xs, err := VectorComponents(data)
	if err != nil {
		return nil, err
	}
	// One allocation per kind instead of three per component.
	vals := make([]pb.Value, len(xs))
	doubles := make([]pb.Value_DoubleValue, len(xs))
	elems := make([]*pb.Value, len(xs))
	for i, x := range xs {
		doubles[i].DoubleValue = x
		vals[i].ValueType = &doubles[i]
		elems[i] = &vals[i]
	}
	return &pb.Value{ValueType: &pb.Value_MapValue{MapValue: &pb.MapValue{Fields: map[string]*pb.Value{
		"__type__": {ValueType: &pb.Value_StringValue{StringValue: "__vector__"}},
		"value":    {ValueType: &pb.Value_ArrayValue{ArrayValue: &pb.ArrayValue{Values: elems}}},
	}}}}, nil
}
