package capacity

import (
	"sync"
	"time"
)

// reservations tracks memory of restores that have been admitted but are not
// yet reflected in the node memory usage. A restore only starts allocating
// memory after it has been admitted, so without reservations every restore
// request of a burst is checked against the same, stale usage. Reservations
// expire after the TTL, by which time the restored memory is expected to show
// up in the node usage.
type reservations struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries []reservation
}

type reservation struct {
	bytes   int64
	expires time.Time
}

func newReservations(ttl time.Duration) *reservations {
	return &reservations{ttl: ttl, now: time.Now}
}

// add reserves bytes until the TTL expires. A TTL of zero disables
// reservations.
func (r *reservations) add(bytes int64) {
	if r.ttl <= 0 || bytes <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, reservation{bytes: bytes, expires: r.now().Add(r.ttl)})
}

// total prunes expired reservations and returns the sum of the rest in bytes.
func (r *reservations) total() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	var total int64
	live := r.entries[:0]
	for _, res := range r.entries {
		if !now.Before(res.expires) {
			continue
		}
		live = append(live, res)
		total += res.bytes
	}
	clear(r.entries[len(live):])
	r.entries = live
	return total
}
