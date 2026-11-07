// Package publisher runs the publisher (sensor) role.
//
// Run opens a session with the broker, waits start_after, then publishes
// every flow at the same time, each at its own rate. msg_ids start at 1 and
// are shared by all flows. Each message is logged before it is sent. After
// the last one, Run waits until every message is confirmed or drain has
// passed, sends BYE and returns.
package publisher
