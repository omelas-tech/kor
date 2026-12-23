package index

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"

	"github.com/omelas-tech/kor/internal/value"
)

// VectorDef is a vector index: every vector of one dimension in one field of a
// collection group.
type VectorDef struct {
	CollectionID string
	Path         string // canonical field path
	Dim          int
}

// Spec is the definition as `kor index list` prints it.
func (d VectorDef) Spec() string {
	return fmt.Sprintf("%s|%s vector(%d)", d.CollectionID, d.Path, d.Dim)
}

var vectorSpec = regexp.MustCompile(`^([^|]+)\|(.+) vector\((\d+)\)$`)

// ParseVectorSpec is the inverse of Spec. ok is false for any other spec.
func ParseVectorSpec(spec string) (d VectorDef, ok bool) {
	m := vectorSpec.FindStringSubmatch(spec)
	if m == nil {
		return VectorDef{}, false
	}
	dim, err := strconv.Atoi(m[3])
	if err != nil {
		return VectorDef{}, false
	}
	return VectorDef{CollectionID: m[1], Path: m[2], Dim: dim}, true
}

// parseVectorIndex reads the vector field of an index entry. found is false
// when the entry has none.
func parseVectorIndex(fi fileIndex) (d VectorDef, found bool, err error) {
	for _, ff := range fi.Fields {
		if len(ff.VectorConfig) == 0 {
			continue
		}
		if found {
			return d, true, fmt.Errorf("vector index: more than one vector field")
		}
		found = true
		var cfg struct {
			Dimension int `json:"dimension"`
		}
		if err := json.Unmarshal(ff.VectorConfig, &cfg); err != nil {
			return d, true, fmt.Errorf("vector index: bad vectorConfig: %w", err)
		}
		if cfg.Dimension < 1 || cfg.Dimension > value.MaxVectorDim {
			return d, true, fmt.Errorf("vector index: dimension %d is not between 1 and %d", cfg.Dimension, value.MaxVectorDim)
		}
		path, err := value.ParseFieldPath(ff.FieldPath)
		if err != nil {
			return d, true, fmt.Errorf("vector index: bad field path %q: %w", ff.FieldPath, err)
		}
		d = VectorDef{CollectionID: fi.CollectionGroup, Path: path.String(), Dim: cfg.Dimension}
	}
	return d, found, nil
}
