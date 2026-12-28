package api

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

// idAttempts is how many ids one allocation draws before it gives up (E10-D007, E10-D008).
const idAttempts = 5

// maxAPIID is 2⁵³ − 1, the largest integer a JavaScript number holds exactly (E10-D008).
const maxAPIID = 1<<53 - 1

// newSessionID draws a session_id: 6 lowercase hex digits, 24 bits from r (E10-D007).
func newSessionID(r io.Reader) (string, error) {
	var b [3]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", fmt.Errorf("api: draw a session_id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// newAPIID draws an api_id uniformly from 1 to 2⁵³ − 1 (E10-D008): 53 bits from r, drawn again on 0.
func newAPIID(r io.Reader) (int64, error) {
	var b [8]byte
	for {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, fmt.Errorf("api: draw an api_id: %w", err)
		}
		if id := int64(binary.BigEndian.Uint64(b[:]) & maxAPIID); id != 0 {
			return id, nil
		}
	}
}

// allocate draws ids until try writes one. An id that taken reports is skipped; one that try finds existing after
// all (errConflict: another replica wrote it since the check, or the mirror had not seen it yet) is given up. Both
// count as a draw, and after attempts draws allocate is errIDsExhausted. Any other error, from draw or try, ends it.
func allocate[T comparable](attempts int, draw func() (T, error), taken func(T) bool, try func(T) error) (T, error) {
	var zero T
	for range attempts {
		id, err := draw()
		if err != nil {
			return zero, err
		}
		if taken(id) {
			continue
		}
		err = try(id)
		if err == nil {
			return id, nil
		}
		if !errors.Is(err, errConflict) {
			return zero, err
		}
	}
	return zero, fmt.Errorf("%w after %d draws", errIDsExhausted, attempts)
}

// availableView is the copy a write is checked against, or errRegionUnavailable.
func (s *Server) availableView() (state.View, error) {
	rd := s.read()
	if !rd.ok {
		return state.View{}, errRegionUnavailable
	}
	return rd.view, nil
}

// sessionIDs is every session_id a key names in view.
func sessionIDs(view state.View) map[string]struct{} {
	out := map[string]struct{}{}
	for key := range view.Entries {
		if id, ok := state.SessionOf(key); ok {
			out[id] = struct{}{}
		}
	}
	return out
}
