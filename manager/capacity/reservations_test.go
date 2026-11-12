package capacity

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReservations(t *testing.T) {
	now := time.Now()
	r := newReservations(15 * time.Second)
	r.now = func() time.Time { return now }

	r.add(1 << 30)
	now = now.Add(5 * time.Second)
	r.add(2 << 30)
	assert.Equal(t, int64(3<<30), r.total())

	now = now.Add(10 * time.Second)
	assert.Equal(t, int64(2<<30), r.total(), "first reservation expired")

	now = now.Add(5 * time.Second)
	assert.Zero(t, r.total(), "all reservations expired")
	assert.Empty(t, r.entries)
}

func TestReservationsDisabled(t *testing.T) {
	r := newReservations(0)
	r.add(1 << 30)
	assert.Zero(t, r.total())
}
