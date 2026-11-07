package transport

import (
	"bytes"
	"math/rand/v2"
	"net"
	"sync"
	"time"
)

const reorderDelay = 5 * time.Millisecond

type lossy struct {
	net.PacketConn
	drop, dup, reorder float64

	mu  sync.Mutex // rand.Rand is not safe for concurrent use
	rng *rand.Rand
}

// NewLossy wraps pc for tests: drops, duplicates or reorders (delays by
// reorderDelay) outgoing datagrams with the given probabilities.
func NewLossy(pc net.PacketConn, drop, dup, reorder float64, rng *rand.Rand) net.PacketConn {
	return &lossy{PacketConn: pc, drop: drop, dup: dup, reorder: reorder, rng: rng}
}

func (l *lossy) WriteTo(b []byte, addr net.Addr) (int, error) {
	l.mu.Lock()
	drop, dup, reorder := l.rng.Float64() < l.drop, l.rng.Float64() < l.dup, l.rng.Float64() < l.reorder
	l.mu.Unlock()
	switch {
	case drop:
		return len(b), nil
	case reorder:
		late := bytes.Clone(b) // caller may reuse b
		time.AfterFunc(reorderDelay, func() { l.PacketConn.WriteTo(late, addr) })
		return len(b), nil
	}
	n, err := l.PacketConn.WriteTo(b, addr)
	if dup && err == nil {
		l.PacketConn.WriteTo(b, addr)
	}
	return n, err
}
