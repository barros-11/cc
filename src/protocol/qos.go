package protocol

// QoS holds the config value: G1 = 1, G2 = 2. Only this package converts to and
// from the wire bit (bit = qos - 1), so no other code sees 0/1.
type QoS uint8

const G1, G2 QoS = 1, 2
