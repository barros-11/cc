# Protocol component
Implements binary serialization and parsing for:
1. SubControl (TCP framing with 2-byte length prefix, CONNECT, CONNECT_ACK, SUBSCRIBE, UNSUBSCRIBE)
2. EventCast (UDP binary header, sequence numbers, message IDs, DATA, ACK)
3. Topic matching logic (3-level hierarchy and wildcard '*' matching)
