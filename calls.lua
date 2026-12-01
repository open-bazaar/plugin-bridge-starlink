-- Long-poll calls from the Bazaar Compute server, forwarded through .ipc and
-- announced back within the server's answer window.
local bcn = require "bcn"
local link = require "link"

local calls = {}

local HOLD_MS = 25000
local GRACE_MS = 5000
local LISTEN_MS = HOLD_MS + GRACE_MS
local ANSWER_MS = 60000
local MAX_BODY_BYTES = 1024 * 1024

local Calls = {}
Calls.__index = Calls

function calls.new(lnk, on_rejected)
	return setmetatable({
		link = lnk,
		on_rejected = on_rejected,
		after = 0,
	}, Calls)
end

local function encode_error(kind, message)
	return bcn.json.encode({
		kind = "error",
		type = kind,
		message = message,
	})
end

local function answer_call(self, call)
	local taken_ms = bcn.monotonic_ms()
	local req = call.request
	local body
	if type(req) ~= "table" or type(req.service) ~= "string" or type(req.method) ~= "string" then
		body = encode_error("ValueError", "malformed call request")
	else
		local args_json = (type(req.args) ~= "table" or next(req.args) == nil) and "[]" or bcn.json.encode(req.args)
		local kwargs_json = (type(req.kwargs) ~= "table" or next(req.kwargs) == nil) and "{}" or bcn.json.encode(req.kwargs)
		local ok, status, wire_or_err = pcall(bcn.call, ".ipc", "call", req.service, req.method, args_json, kwargs_json, ANSWER_MS)
		if self.link.stopping then
			return
		end
		if not ok then
			local kind = (type(status) == "table" and status.code == "GRANT_DENIED") and "PermissionError" or "RuntimeError"
			body = encode_error(kind, tostring(status))
		elseif status ~= "ok" then
			body = encode_error("ValueError", tostring(wire_or_err))
		else
			body = wire_or_err
		end
	end
	if #body > MAX_BODY_BYTES then
		body = encode_error("ResultTooLarge", string.format("the answer is %d bytes, more than the server takes", #body))
	end
	local path = "announce/" .. tostring(call.number)
	while not self.link.stopping and (bcn.monotonic_ms() - taken_ms) < ANSWER_MS do
		local announced, err = self.link:send("announce", "PUT", path, link.REQUEST_MS, nil, body)
		if err == "rejected" then
			self.on_rejected()
			return
		end
		if err == "stopped" or announced ~= nil then
			return
		end
		self.link:back_off()
	end
end

local function parse_listen(body)
	local ok, decoded = pcall(bcn.json.decode, body)
	if not ok then
		return nil, decoded
	end
	if type(decoded) ~= "table" or type(decoded.calls) ~= "table" then
		return nil, "listen response must be a JSON object with a calls list"
	end
	return decoded.calls
end

function Calls:listen()
	while not self.link.stopping do
		local list, err = self.link:send("listen", "GET", "listen", LISTEN_MS, "after=" .. tostring(self.after), nil, parse_listen)
		if err == "rejected" then
			self.on_rejected()
			return
		end
		if err == "stopped" then
			return
		end
		if list == nil then
			self.link:back_off()
		else
			for i = 1, #list do
				local call = list[i]
				if type(call) == "table" and type(call.number) == "number" then
					if call.number > self.after then
						self.after = call.number
					end
					bcn.fork(answer_call, self, call)
				end
			end
		end
	end
end

return calls
