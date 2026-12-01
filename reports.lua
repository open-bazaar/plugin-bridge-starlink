-- Audit event queue and batch reporter: events arrive pre-encoded from .audit,
-- stay queued up to BATCH_BYTES, omit oversized payloads, and drop once confirmed.
local bcn = require "bcn"
local link = require "link"

local reports = {}

local BATCH_BYTES = 512 * 1024

local Reports = {}
Reports.__index = Reports

function reports.new(lnk, on_rejected)
	return setmetatable({
		link = lnk,
		on_rejected = on_rejected,
		q_run = {},
		q_seq = {},
		q_json = {},
		head = 1,
		tail = 0,
		bytes = 0,
		dropped = 0,
		wait_co = nil,
		last_run_id = nil,
		last_prefix = nil,
		last_env_len = 0,
		batch_buf = {},
	}, Reports)
end

function Reports:envelope(run_id)
	if run_id ~= self.last_run_id then
		self.last_run_id = run_id
		self.last_prefix = '{"run_id":' .. bcn.json.encode(run_id) .. ',"events":['
		self.last_env_len = #self.last_prefix + 2
	end
	return self.last_prefix, self.last_env_len
end

function Reports:stop()
	local co = self.wait_co
	if co ~= nil then
		self.wait_co = nil
		bcn.wakeup(co)
	end
end

function Reports:put(run_id, sequence, json_line)
	if self.link.stopping or type(run_id) ~= "string" or type(sequence) ~= "number" or type(json_line) ~= "string" then
		return
	end
	local _, env_len = self:envelope(run_id)
	local encoded = json_line
	if env_len + #encoded > BATCH_BYTES then
		local ok, ev = pcall(bcn.json.decode, encoded)
		if ok and type(ev) == "table" then
			local payload_bytes = 4
			if ev.payload ~= nil then
				local ok_p, enc_p = pcall(bcn.json.encode, ev.payload)
				payload_bytes = (ok_p and type(enc_p) == "string") and #enc_p or 0
			end
			ev.payload = { omitted = payload_bytes }
			local ok_enc, compact = pcall(bcn.json.encode, ev)
			if ok_enc then
				encoded = compact
			end
		end
	end
	local size = #encoded
	if env_len + size > BATCH_BYTES or self.bytes + size > BATCH_BYTES then
		self.dropped = self.dropped + 1
		return
	end
	local tail = self.tail + 1
	self.tail = tail
	self.q_run[tail] = run_id
	self.q_seq[tail] = sequence
	self.q_json[tail] = encoded
	self.bytes = self.bytes + size
	local co = self.wait_co
	if co ~= nil then
		self.wait_co = nil
		bcn.wakeup(co)
	end
end

local function parse_report(body)
	local ok, confirmed = pcall(bcn.json.decode, body)
	if not ok then
		return nil, confirmed
	end
	if type(confirmed) ~= "table" or type(confirmed.run_id) ~= "string" or type(confirmed.sequence) ~= "number" then
		return nil, "report response must include run_id and sequence"
	end
	return confirmed
end

function Reports:send()
	local buf = self.batch_buf
	while not self.link.stopping do
		while self.head > self.tail and not self.link.stopping do
			local co = coroutine.running()
			self.wait_co = co
			bcn.wait(co)
			if self.wait_co == co then
				self.wait_co = nil
			end
		end
		if self.link.stopping then
			return
		end
		local head = self.head
		local run_id = self.q_run[head]
		local prefix, size = self:envelope(run_id)
		local count = 0
		for i = head, self.tail do
			if self.q_run[i] ~= run_id then
				break
			end
			local item = self.q_json[i]
			local more = #item + (count > 0 and 1 or 0)
			if size + more > BATCH_BYTES then
				break
			end
			count = count + 1
			buf[count] = item
			size = size + more
		end
		local body = prefix .. table.concat(buf, ",", 1, count) .. "]}"
		for i = 1, count do
			buf[i] = nil
		end
		local confirmed, err = self.link:send("report", "POST", "report", link.REQUEST_MS, nil, body, parse_report)
		if err == "rejected" then
			self.on_rejected()
			return
		end
		if err == "stopped" then
			return
		end
		if confirmed == nil then
			self.link:back_off()
		else
			local popped = 0
			while self.head <= self.tail
				and self.q_run[self.head] == confirmed.run_id
				and self.q_seq[self.head] <= confirmed.sequence do
				local idx = self.head
				self.bytes = self.bytes - #self.q_json[idx]
				self.q_run[idx] = nil
				self.q_seq[idx] = nil
				self.q_json[idx] = nil
				self.head = idx + 1
				popped = popped + 1
			end
			if self.head > self.tail then
				self.head = 1
				self.tail = 0
				self.bytes = 0
			end
			if self.dropped > 0 then
				bcn.log.warning("%d audit events were dropped while the server did not take them", self.dropped)
				self.dropped = 0
			end
			if popped == 0 and self.head <= self.tail and self.q_run[self.head] == confirmed.run_id then
				self.link:back_off()
			end
		end
	end
end

return reports
