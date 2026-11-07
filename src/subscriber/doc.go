// Package subscriber runs the subscriber (operations centre) role.
//
// Not implemented yet: Run prints a line and returns.
package subscriber

// TODO(subscriber): Run skeleton: start time, LoadConfig, OpenLog, UDP socket + transport.New + go Serve, Dial, initial SUBSCRIBEs, BYE and return at duration
// TODO(subscriber): `at` scheduler with time.AfterFunc relative to process start
// TODO(subscriber): deliver: log G1 always, G2 through a seen-set keyed by (topic, msg_id)
// TODO(test): under loss, G1 logs show some duplicate (topic, msg_id) lines and G2 logs show none
