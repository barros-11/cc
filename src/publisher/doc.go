// Package publisher runs the publisher (sensor) role: opens a session with its
// broker, publishes each configured flow at its rate, logs every message, and
// keeps retransmitting until all are confirmed or drain runs out. Run is the
// only export.
//
// # Must not
//
//   - receive or log DATA (it only gets ACKs)
//   - import broker or subscriber
//
// # Flow
//
//  1. LoadConfig, OpenLog. UDP socket into transport.New, go Serve (for
//     ACKs). transport.Dial(broker_control, RolePublisher, id): returns after
//     HELLO_OK.
//  2. Wait start_after.
//  3. Per flow: count messages, one every 1/rate seconds (time.Ticker). Per
//     message: next msg_id, small synthetic payload, Log.Write, transport.Send
//     with the flow's qos. One log line per message, not per retransmission.
//  4. After the last message: wait until Unacked is 0 or drain has passed,
//     send BYE, return nil.
//
// # Decisions
//
// From D2:
//
//	Client starts the start_after timer after HELLO_OK.
//
// From D3:
//
//	msg_id : end-to-end, never changes across hops. uint32 counter per
//	         publisher starting at 1. Logged as its decimal string.
//	 - Keep every datagram under ~1400 bytes (avoid IP fragmentation, which
//	   would double loss odds and clutter captures). The publisher generates
//	   its own small synthetic payloads (< ~100 bytes), so this is a cap in the
//	   publisher, not something to handle.
package publisher

// Work items
//
// TODO(publisher): Run skeleton: LoadConfig, OpenLog, UDP socket + transport.New + go Serve, Dial, return at the end of drain
// TODO(publisher): wait start_after, then the paced loop per flow with time.Ticker; one msg_id counter for all flows
// TODO(publisher): synthetic payload under 100 bytes
// TODO(publisher): drain: poll Unacked until 0 or drain passes, then BYE
// TODO(test): pub log line count equals the sum of count over publish entries; msg_ids 1..N, no gaps
//
// OPEN(publisher): several publish flows: run them in parallel (one goroutine each) or one after another?
