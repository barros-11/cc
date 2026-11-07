// Package common parses the config file and writes the publication/delivery log.
//
// # Must not
//
//   - touch sockets or know about sessions
//   - import transport or any role package
//   - validate config content: the teacher confirmed it is always valid
//
// Clock: log timestamps are time.Now().UnixMilli(), wall clock, not time since
// start. No helper until a second caller needs one.
//
// # Formats (from the assignment)
//
// Config: lines `key = value`, `#` starts a comment to end of line. A value is
// a first term followed by `name=value` options:
//
//	publish   = <topic> qos=<1|2> count=<n> rate=<per second>   (fixed pace, not a cap)
//	subscribe = <filter> qos=<1|2>
//	at        = <seconds> subscribe=<filter> qos=<1|2>
//	at        = <seconds> unsubscribe=<filter>
//
// Keys once per role: bind, control_port, data_port (broker); broker_control,
// log (publisher, subscriber); duration (broker, subscriber); start_after,
// drain (publisher); evict_after (broker). Zero or more: peer, publish,
// subscribe, at. No defaults: every key is present.
//
// Topics: exactly 3 levels region/station/metric, no wildcard. Filters: a full
// topic, or a prefix ending in /* (north/station7/*, north/*); wildcard only at
// the end. Overlapping filters give ONE copy per publication with the
// strongest matching qos, never above the flow's qos.
//
// # Decisions
//
// From D3 (msg_id):
//
//	Logged as its decimal string.
//
// Log file:
//
//	A log left by an earlier run is replaced (O_TRUNC). msg_ids restart at 1 on
//	every run, so appending would mix runs and break the log comparison.
package common
