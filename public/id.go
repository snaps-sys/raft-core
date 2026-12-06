package publicInterface

import "math"

// Custom types for compile-time checking
type NodeId uint64
type Term uint64
type Index uint64
type RequestId uint64

// Used pointer to mutate the value instead of returning a new value then assigning it
// term := Term(1)
// term.Next() -> updates the value of term instead of returning a new value
func (t *Term) next() {
	// Prevent overflow
	if *t == math.MaxUint64 {
		return
	}

	*t = *t + 1
}
