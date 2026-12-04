-- Wireshark dissector for SubControl (TCP) and EventCast (UDP), the protocols in src/protocol.
-- Install: copy to ~/.local/lib/wireshark/plugins/ (or run wireshark -X lua_script:test/wireshark/cc.lua).
-- Filters: subcontrol, eventcast, eventcast.type == 1, eventcast.msg_id == 42, subcontrol.filter contains "north".

-- The broker ports of every scenario; the clients' ports are ephemeral, so traffic is matched by the broker's end.
local control_ports = { 7310, 7320, 7330 }
local data_ports = { 7311, 7321, 7331 }

local control_types = { [1] = "HELLO", [2] = "HELLO_OK", [3] = "SUBSCRIBE", [4] = "UNSUBSCRIBE", [5] = "BYE" }
local event_types = { [1] = "DATA", [2] = "ACK", [3] = "BUNDLE" }
local roles = { [1] = "publisher", [2] = "subscriber", [3] = "broker" }
local qos_names = { [0] = "G1", [1] = "G2" }

local subcontrol = Proto("subcontrol", "CC SubControl")
local control_fields = {
	length = ProtoField.uint16("subcontrol.length", "Length", base.DEC),
	type = ProtoField.uint8("subcontrol.type", "Type", base.DEC, control_types, 0xF0),
	role = ProtoField.uint8("subcontrol.role", "Role", base.DEC, roles, 0x06),
	qos = ProtoField.uint8("subcontrol.qos", "QoS", base.DEC, qos_names, 0x01),
	udp_port = ProtoField.uint16("subcontrol.udp_port", "UDP port", base.DEC),
	id = ProtoField.string("subcontrol.id", "Id"),
	data_port = ProtoField.uint16("subcontrol.data_port", "Data port", base.DEC),
	filter = ProtoField.string("subcontrol.filter", "Filter"),
}
subcontrol.fields = control_fields

local eventcast = Proto("eventcast", "CC EventCast")
local event_fields = {
	type = ProtoField.uint8("eventcast.type", "Type", base.DEC, event_types, 0xF0),
	qos = ProtoField.uint8("eventcast.qos", "QoS", base.DEC, qos_names, 0x01),
	seq = ProtoField.uint32("eventcast.seq", "Seq", base.DEC),
	msg_id = ProtoField.uint32("eventcast.msg_id", "Msg id", base.DEC),
	topic = ProtoField.string("eventcast.topic", "Topic"),
	payload = ProtoField.string("eventcast.payload", "Payload"),
	received = ProtoField.uint8("eventcast.received", "Also received", base.HEX),
	acked = ProtoField.string("eventcast.acked", "Acknowledged seqs"),
	count = ProtoField.uint16("eventcast.count", "Records", base.DEC),
	topic_count = ProtoField.uint8("eventcast.topic_count", "Topics", base.DEC),
	record = ProtoField.none("eventcast.record", "Record"),
	topic_index = ProtoField.uint8("eventcast.topic_index", "Topic index", base.DEC, nil, 0x7F),
	record_qos = ProtoField.uint8("eventcast.record_qos", "QoS", base.DEC, qos_names, 0x80),
	payload_len = ProtoField.uint32("eventcast.payload_len", "Payload length", base.DEC),
}
eventcast.fields = event_fields

-- Strings carry a 1-byte length prefix; returns the text and the offset after it, or nil past the end.
local function read_string(buffer, offset)
	if offset >= buffer:len() then return nil end
	local length = buffer(offset, 1):uint()
	if offset + 1 + length > buffer:len() then return nil end
	return buffer(offset + 1, length), offset + 1 + length
end

local function dissect_control_frame(buffer, pinfo, tree)
	local length = buffer(0, 2):uint()
	local type_byte = buffer(2, 1):uint()
	local name = control_types[bit.rshift(type_byte, 4)] or "unknown"
	local subtree = tree:add(subcontrol, buffer(0, 2 + length), "SubControl " .. name)
	subtree:add(control_fields.length, buffer(0, 2))
	subtree:add(control_fields.type, buffer(2, 1))
	local summary = name
	if name == "HELLO" then
		subtree:add(control_fields.role, buffer(2, 1))
		subtree:add(control_fields.udp_port, buffer(3, 2))
		local id = read_string(buffer, 5)
		if id then
			subtree:add(control_fields.id, id)
			summary = string.format("HELLO %s %s udp_port=%d", roles[bit.rshift(bit.band(type_byte, 0x06), 1)] or "?",
				id:string(), buffer(3, 2):uint())
		end
	elseif name == "HELLO_OK" then
		subtree:add(control_fields.data_port, buffer(3, 2))
		summary = "HELLO_OK data_port=" .. buffer(3, 2):uint()
	elseif name == "SUBSCRIBE" or name == "UNSUBSCRIBE" then
		local filter = read_string(buffer, 3)
		if filter then
			subtree:add(control_fields.filter, filter)
			summary = name .. " " .. filter:string()
		end
		if name == "SUBSCRIBE" then
			subtree:add(control_fields.qos, buffer(2, 1))
			summary = summary .. " " .. qos_names[bit.band(type_byte, 1)]
		end
	end
	return summary
end

-- Frames are [length: 2][type byte][body]; tcp_dissect_pdus reassembles them across segments and splits several per segment.
local function control_frame_length(buffer, pinfo, offset)
	return buffer(offset, 2):uint() + 2
end

local function dissect_control(buffer, pinfo, tree)
	pinfo.cols.protocol = "SubControl"
	local summary = dissect_control_frame(buffer, pinfo, tree)
	-- tcp_dissect_pdus calls this once per frame; the Info column lists them all.
	if pinfo.private.cc_seen == tostring(pinfo.number) then
		pinfo.cols.info:append(", " .. summary)
	else
		pinfo.cols.info:set(summary)
		pinfo.private.cc_seen = tostring(pinfo.number)
	end
	return buffer:len()
end

function subcontrol.dissector(buffer, pinfo, tree)
	dissect_tcp_pdus(buffer, tree, 2, control_frame_length, dissect_control)
	return buffer:len()
end

-- payload_len is an unsigned varint, 7 bits per byte, lowest first; returns the value and its byte count.
local function read_varint(buffer, offset)
	local value, shift = 0, 0
	for index = 0, 3 do
		if offset + index >= buffer:len() then return nil end
		local byte = buffer(offset + index, 1):uint()
		value = value + bit.lshift(bit.band(byte, 0x7F), shift)
		if bit.band(byte, 0x80) == 0 then return value, index + 1 end
		shift = shift + 7
	end
	return nil
end

local function dissect_bundle(buffer, subtree)
	local count = buffer(5, 2):uint()
	local topic_count = buffer(7, 1):uint()
	subtree:add(event_fields.count, buffer(5, 2))
	subtree:add(event_fields.topic_count, buffer(7, 1))
	local topics, offset = {}, 8
	for index = 0, topic_count - 1 do
		local topic, next_offset = read_string(buffer, offset)
		if not topic then return "malformed topic table" end
		topics[index] = topic:string()
		subtree:add(event_fields.topic, topic):prepend_text(string.format("[%d] ", index))
		offset = next_offset
	end
	local ids = {}
	for index = 1, count do
		if offset + 5 > buffer:len() then return "malformed record" end
		local qos_topic = buffer(offset, 1):uint()
		local payload_len, varint_bytes = read_varint(buffer, offset + 5)
		if not payload_len or offset + 5 + varint_bytes + payload_len > buffer:len() then return "malformed record" end
		local length = 5 + varint_bytes + payload_len
		local topic = topics[bit.band(qos_topic, 0x7F)] or "?"
		local msg_id = buffer(offset + 1, 4):uint()
		local record = subtree:add(event_fields.record, buffer(offset, length))
		record:set_text(string.format("Record %d: %s %d %s", index, topic, msg_id, qos_names[bit.rshift(qos_topic, 7)]))
		record:add(event_fields.record_qos, buffer(offset, 1))
		record:add(event_fields.topic_index, buffer(offset, 1)):append_text(" (" .. topic .. ")")
		record:add(event_fields.msg_id, buffer(offset + 1, 4))
		record:add(event_fields.payload_len, buffer(offset + 5, varint_bytes), payload_len)
		if payload_len > 0 then record:add(event_fields.payload, buffer(offset + 5 + varint_bytes, payload_len)) end
		ids[#ids + 1] = topic .. " " .. msg_id
		offset = offset + length
	end
	return string.format("%d record(s): %s", count, table.concat(ids, ", "))
end

function eventcast.dissector(buffer, pinfo, tree)
	if buffer:len() < 5 then return 0 end
	local type_byte = buffer(0, 1):uint()
	local name = event_types[bit.rshift(type_byte, 4)]
	if not name then return 0 end
	pinfo.cols.protocol = "EventCast"
	local subtree = tree:add(eventcast, buffer(), "EventCast " .. name)
	subtree:add(event_fields.type, buffer(0, 1))
	subtree:add(event_fields.seq, buffer(1, 4))
	local seq = buffer(1, 4):uint()
	local summary
	if name == "DATA" then
		subtree:add(event_fields.qos, buffer(0, 1))
		subtree:add(event_fields.msg_id, buffer(5, 4))
		local topic, offset = read_string(buffer, 9)
		if topic then
			subtree:add(event_fields.topic, topic)
			if offset < buffer:len() then subtree:add(event_fields.payload, buffer(offset)) end
			summary = string.format("DATA seq=%d %s %d %s", seq, topic:string(), buffer(5, 4):uint(), qos_names[bit.band(type_byte, 1)])
		else
			summary = string.format("DATA seq=%d malformed", seq)
		end
	elseif name == "ACK" then
		local received = buffer:len() >= 6 and buffer(5, 1):uint() or 0
		local acked = { tostring(seq) }
		for index = 0, 7 do
			if bit.band(received, bit.lshift(1, index)) ~= 0 then acked[#acked + 1] = tostring(seq - 1 - index) end
		end
		if buffer:len() >= 6 then subtree:add(event_fields.received, buffer(5, 1)) end
		subtree:add(event_fields.acked, table.concat(acked, ", "))
		summary = "ACK seq=" .. table.concat(acked, ",")
	else
		summary = string.format("BUNDLE seq=%d %s", seq, dissect_bundle(buffer, subtree))
	end
	pinfo.cols.info:set(summary)
	return buffer:len()
end

local tcp_ports = DissectorTable.get("tcp.port")
for _, port in ipairs(control_ports) do tcp_ports:add(port, subcontrol) end
local udp_ports = DissectorTable.get("udp.port")
for _, port in ipairs(data_ports) do udp_ports:add(port, eventcast) end
