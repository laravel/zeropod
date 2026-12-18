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

	r.add("first", 1<<30)
	now = now.Add(5 * time.Second)
	r.add("second", 2<<30)
	assert.Equal(t, int64(3<<30), r.totalExcept(""))
	now = now.Add(time.Second)
	r.add("second", 3<<30)
	assert.Equal(t, int64(4<<30), r.totalExcept(""), "retry replaces the previous estimate")
	assert.Equal(t, int64(1<<30), r.totalExcept("second"))

	now = now.Add(9 * time.Second)
	assert.Equal(t, int64(3<<30), r.totalExcept(""), "first reservation expired")

	now = now.Add(5 * time.Second)
	assert.Equal(t, int64(3<<30), r.totalExcept(""), "retry refreshed the expiry")
	now = now.Add(time.Second)
	assert.Zero(t, r.totalExcept(""), "all reservations expired")
	assert.Empty(t, r.entries)
}

func TestReservationsDisabled(t *testing.T) {
	r := newReservations(0)
	r.add("first", 1<<30)
	assert.Zero(t, r.totalExcept(""))
}
