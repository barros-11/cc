package transport

import (
	"math/rand/v2"
	"net"
	"net/netip"
	"testing"
	"time"

	"cc/protocol"
)

func TestSeqBefore(t *testing.T) {
	for _, tc := range []struct {
		a, b uint32
		want bool
	}{
		{0xFFFFFFFF, 0, true},
		{0, 0xFFFFFFFF, false},
		{1, 2, true},
		{2, 1, false},
		{5, 5, false},
	} {
		if got := seqBefore(tc.a, tc.b); got != tc.want {
			t.Errorf("seqBefore(%#x, %#x) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func listen(t *testing.T) (net.PacketConn, netip.AddrPort) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return pc, pc.LocalAddr().(*net.UDPAddr).AddrPort()
}

func TestSendServeLossy(t *testing.T) {
	cfg := Config{Window: 4, RTO: 20 * time.Millisecond, MaxRetries: 100}
	pcA, addrA := listen(t)
	pcB, addrB := listen(t)
	a := New(NewLossy(pcA, 0.2, 0.1, 0.1, rand.New(rand.NewPCG(1, 2))), cfg)
	b := New(NewLossy(pcB, 0.2, 0.1, 0.1, rand.New(rand.NewPCG(3, 4))), cfg)
	a.AddPeer(addrB)
	b.AddPeer(addrA)

	got := make(chan protocol.Data, 10000)
	errs := make(chan error, 2)
	go func() { errs <- a.Serve(func(netip.AddrPort, protocol.Data) {}) }()
	go func() { errs <- b.Serve(func(_ netip.AddrPort, d protocol.Data) { got <- d }) }()

	const N = 100
	for i := range N {
		if err := a.Send(addrB, protocol.Data{QoS: protocol.G1, MsgID: uint32(i), Topic: "north/s1/temp", Payload: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}

	seen := map[uint32]bool{}
	deadline := time.After(10 * time.Second)
	for len(seen) < N {
		select {
		case d := <-got:
			// a's seq counter for b starts at 0, so seq must equal msg_id on
			// every copy, retransmissions included.
			if d.Seq != d.MsgID || d.Payload[0] != byte(d.MsgID) || d.Topic != "north/s1/temp" {
				t.Fatalf("bad datagram %+v", d)
			}
			seen[d.MsgID] = true
		case <-deadline:
			t.Fatalf("delivered %d of %d", len(seen), N)
		}
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if n, _ := a.Unacked(addrB); n == 0 {
			break
		} else if time.Now().After(end) {
			t.Fatalf("Unacked = %d", n)
		}
	}

	a.Close()
	b.Close()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	hellos := make(chan protocol.Control, 1)
	go func() {
		s, err := ln.Accept()
		if err != nil {
			return
		}
		defer s.Close()
		m, _ := protocol.ReadFrame(s)
		hellos <- m
		protocol.WriteFrame(s, protocol.HelloOK{DataPort: 4242})
		protocol.ReadFrame(s) // hold the session open until the client closes
	}()

	pc, _ := listen(t)
	c := New(pc, Config{Window: 1, RTO: time.Second, MaxRetries: 3})
	defer c.Close()
	ctrl, data, err := Dial(ln.Addr().String(), protocol.RoleSubscriber, "sub1", c)
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()

	want := protocol.Hello{Role: protocol.RoleSubscriber, UDPPort: c.LocalPort(), ID: "sub1"}
	if h := <-hellos; h != want {
		t.Fatalf("broker got %+v, want %+v", h, want)
	}
	if data != netip.MustParseAddrPort("127.0.0.1:4242") {
		t.Fatalf("brokerData = %v", data)
	}
	if !c.known(data) {
		t.Fatal("Dial did not AddPeer the broker data address")
	}
}
