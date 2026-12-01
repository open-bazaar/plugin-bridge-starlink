-- Starlink plugin entrypoint: links the node to a Bazaar Compute server,
-- forwarding incoming remote calls through .ipc and streaming audit events.
local bcn = require "bcn"
local calls_mod = require "calls"
local link_mod = require "link"
local reports_mod = require "reports"

local active_link
local active_reports
local rejected = false

local function is_space(b)
	return b == 32 or b == 9 or b == 10 or b == 13
end

local function trim_space(s)
	local i, j = 1, #s
	while i <= j and is_space(string.byte(s, i)) do
		i = i + 1
	end
	while j >= i and is_space(string.byte(s, j)) do
		j = j - 1
	end
	if i > j then
		return ""
	end
	if i == 1 and j == #s then
		return s
	end
	return string.sub(s, i, j)
end

local function trim_trailing_slashes(s)
	local j = #s
	while j > 0 and string.byte(s, j) == 47 do
		j = j - 1
	end
	if j == #s then
		return s
	end
	return string.sub(s, 1, j)
end

local function validate_server(raw)
	if type(raw) ~= "string" then
		bcn.error("INVALID_CONFIG", "starlink server URL is required")
	end
	local trimmed = trim_trailing_slashes(trim_space(raw))
	local is_http = string.find(trimmed, "http://", 1, true) == 1 and #trimmed > 7
	local is_https = string.find(trimmed, "https://", 1, true) == 1 and #trimmed > 8
	if not is_http and not is_https then
		bcn.error("INVALID_CONFIG", "starlink server must be an http:// or https:// URL")
	end
	return trimmed
end

local function validate_token(raw)
	if type(raw) ~= "string" then
		bcn.error("INVALID_CONFIG", "starlink credential is missing: configure token or token_env")
	end
	local trimmed = trim_space(raw)
	if trimmed == "" then
		bcn.error("INVALID_CONFIG", "starlink credential is missing: configure token or token_env")
	end
	return trimmed
end

local function cleanup()
	if active_link ~= nil then
		active_link:stop()
	end
	if active_reports ~= nil then
		active_reports:stop()
	end
	pcall(bcn.audit.unsubscribe)
	pcall(bcn.call, ".ipc", "cancel")
end

local function on_rejected()
	if rejected then
		return
	end
	rejected = true
	local base = active_link and active_link.base or ""
	cleanup()
	local message = "the server at " .. base .. " does not take the token"
	bcn.audit.publish("starlink.rejected", link_mod.CONTEXT, { server = base }, nil, {
		kind = "Rejected",
		message = message,
	})
	bcn.log.error("%s", message)
	bcn.exit()
end

local quit = bcn.quit
bcn.quit = function()
	cleanup()
	quit()
end

local function run_listen(c)
	c:listen()
end

local function run_reports(r)
	r:send()
end

bcn.start({
	start = function(opts)
		if active_link ~= nil then
			bcn.error("ALREADY_STARTED", "starlink is already running")
		end
		if type(opts) ~= "table" then
			bcn.error("INVALID_CONFIG", "starlink options must be a table")
		end
		local server = validate_server(opts.server)
		local token = validate_token(opts.token)
		local base = server .. "/starlink/v1"
		active_link = link_mod.new(base, token)
		active_reports = reports_mod.new(active_link, on_rejected)
		local active_calls = calls_mod.new(active_link, on_rejected)
		bcn.audit.subscribe("raw")
		bcn.fork(run_listen, active_calls)
		bcn.fork(run_reports, active_reports)
		return true
	end,
	audit = function(run_id, sequence, json_line)
		if active_reports ~= nil then
			active_reports:put(run_id, sequence, json_line)
		end
	end,
})
