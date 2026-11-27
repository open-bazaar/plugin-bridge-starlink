-- Official Starlink bridge plugin implementing the 3-endpoint pull/report protocol:
--   GET  /listen?after=<n>
--   PUT  /announce/<number>
--   POST /report

local task = require("bazaar.task")
local timers = require("bazaar.timers")
local http = require("bazaar.http")
local json = require("bazaar.json")
local time = require("bazaar.time")
local log = require("bazaar.log")
local secrets = require("bazaar.secrets")
local kv = require("bazaar.kv")
local api = require("bazaar.api")

local BATCH_BYTES = 512 * 1024
local MAX_BODY_BYTES = 1024 * 1024
local FIRST_BACKOFF_MS = 1000
local LAST_BACKOFF_MS = 60000
local REQUEST_TIMEOUT_MS = 30000
local LISTEN_TIMEOUT_MS = 90000
local ANNOUNCE_DEADLINE_MS = 60000
local DEFAULT_REPORT_INTERVAL_MS = 1500
local MIN_REPORT_INTERVAL_MS = 250
local KV_AFTER_SEQ = "starlink:after_seq"

local baseUrl = ""
local authToken = ""
local reportIntervalMs = DEFAULT_REPORT_INTERVAL_MS
local stopping = false
local afterCall = 0
local afterSeq = 0
local queueBytes = 0
local eventQueue = {} -- FIFO queue of { runId, seq, encoded }
local queueHead = 1
local queueTail = 0
local activeTimers = {}

local function isNull(v)
  return v == nil or v == json.null
end

local function nonEmptyString(v)
  if type(v) == "string" and v ~= "" then
    return v
  end
  return nil
end

local function stringOrEmpty(v)
  if isNull(v) then
    return ""
  end
  local t = type(v)
  if t == "string" then
    return v
  end
  if t == "number" then
    return tostring(v)
  end
  return ""
end

local function trim(v)
  return (stringOrEmpty(v):gsub("^%s+", ""):gsub("%s+$", ""))
end

local function finiteNumber(v)
  if isNull(v) then
    return nil
  end
  local n = tonumber(v)
  if n == nil or n ~= n or n == math.huge or n == -math.huge then
    return nil
  end
  return n
end

local function nowMs()
  if timers.nowMs then
    return timers.nowMs()
  end
  return time.nowMs()
end

local function clampDelayMs(ms)
  local maxDelay = finiteNumber(timers.maxDelayMs) or (24 * 60 * 60 * 1000)
  local n = math.floor(finiteNumber(ms) or 0)
  if n < 0 then
    return 0
  end
  if n > maxDelay then
    return math.floor(maxDelay)
  end
  return n
end

local function queueEmpty()
  return queueHead > queueTail
end

local function queuePeek()
  if queueHead > queueTail then
    return nil
  end
  return eventQueue[queueHead]
end

local function queuePush(item)
  queueTail = queueTail + 1
  eventQueue[queueTail] = item
  queueBytes = queueBytes + #item.encoded
end

local function queuePop()
  if queueHead > queueTail then
    return nil
  end
  local item = eventQueue[queueHead]
  eventQueue[queueHead] = nil
  queueHead = queueHead + 1
  if queueHead > queueTail then
    queueHead = 1
    queueTail = 0
  end
  queueBytes = queueBytes - #item.encoded
  return item
end

local function cancellableSleep(ms)
  if stopping then
    return false
  end
  local createOk, created = pcall(timers.create, clampDelayMs(ms))
  if not createOk or created == nil then
    return false
  end
  local timer <close> = created
  activeTimers[timer] = true
  local ok = pcall(function()
    timer:wait()
  end)
  activeTimers[timer] = nil
  return ok and not stopping
end

local function linkFetch(method, relPath, body, opts)
  local cleanPath = stringOrEmpty(relPath):gsub("^/+", "")
  local url = baseUrl .. "/" .. cleanPath
  local headers = {
    Authorization = "Bearer " .. authToken,
  }
  if body ~= nil then
    headers["Content-Type"] = "application/json"
  end

  local req = {
    url = url,
    method = method,
    headers = headers,
  }
  if body ~= nil then
    req.body = body
  end
  if type(opts) == "table" and type(opts.timeoutMs) == "number" and opts.timeoutMs > 0 then
    req.timeoutMs = clampDelayMs(opts.timeoutMs)
  end

  local res = http.request(req)
  local text = type(res.body) == "string" and res.body or ""
  if res.status == 401 then
    error("starlink: server rejected token at " .. baseUrl)
  end
  if not res.ok then
    return { ok = false, status = res.status, text = text }
  end
  return { ok = true, status = res.status, text = text }
end

local function handleServerCall(call)
  if type(call) ~= "table" then
    return
  end
  local rawNum = finiteNumber(call.number)
  local num = rawNum and math.floor(rawNum) or 0
  local req = type(call.request) == "table" and call.request or {}
  local method = type(req.method) == "string" and req.method or ""
  local params = type(req.params) == "table" and req.params or {}

  local payloadObj
  local ok, result = pcall(api.call, method, params)
  if ok then
    payloadObj = { ok = true, result = result }
  else
    payloadObj = {
      ok = false,
      error = { type = "Error", message = tostring(result) },
    }
  end

  local body = json.encode(payloadObj)
  if #body > MAX_BODY_BYTES then
    body = json.encode({
      ok = false,
      error = {
        type = "ResultTooLarge",
        message = "answer exceeds " .. tostring(MAX_BODY_BYTES) .. " byte limit",
      },
    })
  end

  local deadline = nowMs() + ANNOUNCE_DEADLINE_MS
  local backoff = FIRST_BACKOFF_MS
  while (not stopping) and nowMs() < deadline do
    local fetchOk, res = pcall(linkFetch, "PUT", "announce/" .. tostring(num), body, {
      timeoutMs = REQUEST_TIMEOUT_MS,
    })
    if not fetchOk then
      if stopping then
        return
      end
      log.error("starlink announce fatal error", { error = tostring(res) })
      return
    end
    if res.ok then
      return
    end
    if not cancellableSleep(backoff) then
      return
    end
    backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
  end
end

local function listenLoop()
  local backoff = FIRST_BACKOFF_MS
  while not stopping do
    local ok, res = pcall(linkFetch, "GET", "listen?after=" .. tostring(afterCall), nil, {
      timeoutMs = LISTEN_TIMEOUT_MS,
    })
    if stopping then
      break
    end
    if not ok then
      log.warn("starlink listen error", { error = tostring(res), backoff = backoff })
      if not cancellableSleep(backoff) then
        break
      end
      backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
    elseif not res.ok then
      log.warn("starlink listen non-2xx", { status = res.status })
      if not cancellableSleep(backoff) then
        break
      end
      backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
    else
      backoff = FIRST_BACKOFF_MS
      local decOk, parsed
      if #res.text > 0 then
        decOk, parsed = pcall(json.decode, res.text)
      else
        decOk, parsed = true, {}
      end
      if not decOk then
        log.warn("starlink listen invalid json", { error = tostring(parsed) })
      elseif type(parsed) == "table" and type(parsed.calls) == "table" then
        for _, call in ipairs(parsed.calls) do
          if type(call) == "table" then
            local callNum = finiteNumber(call.number)
            if callNum then
              callNum = math.floor(callNum)
              if callNum > afterCall then
                afterCall = callNum
              end
            end
            task.fork(handleServerCall, call)
          end
        end
      end
    end
  end
end

local function enqueueEvent(ev)
  local runId = stringOrEmpty(ev.runId)
  local rawSeq = finiteNumber(ev.seq)
  local seq = rawSeq and math.floor(rawSeq) or 0
  local createdAt = time.nowMs()
  if not isNull(ev.createdAt) then
    local ct = type(ev.createdAt)
    if ct == "number" then
      local n = finiteNumber(ev.createdAt)
      if n and n ~= 0 then
        createdAt = math.floor(n)
      end
    elseif ct == "string" and ev.createdAt ~= "" then
      createdAt = ev.createdAt
    end
  end
  local eventType = not isNull(ev.type) and ev.type or nil
  local payload = type(ev.payload) == "table" and ev.payload or {}

  local encoded = json.encode({
    sequence = seq,
    run_id = runId,
    event_type = eventType,
    agent_id = stringOrEmpty(ev.agentId),
    actor_id = stringOrEmpty(ev.actorId),
    plugin_id = stringOrEmpty(ev.pluginId),
    payload = payload,
    created_at = createdAt,
  })
  if #encoded + 64 > BATCH_BYTES then
    encoded = json.encode({
      sequence = seq,
      run_id = runId,
      event_type = eventType,
      payload = { omitted = #encoded },
      created_at = createdAt,
    })
  end
  if queueBytes + #encoded > BATCH_BYTES then
    -- Bounded 512 KiB memory budget: drop oldest when full.
    while not queueEmpty() and queueBytes + #encoded > BATCH_BYTES do
      queuePop()
    end
  end
  if #encoded <= BATCH_BYTES then
    queuePush({ runId = runId, seq = seq, encoded = encoded })
  end
end

local function flushEventsOnce()
  if stopping then
    return
  end
  local sinceOk, res = pcall(api.call, "events.since", { afterSeq = afterSeq })
  if sinceOk then
    local events = (type(res) == "table" and type(res.events) == "table") and res.events or {}
    for _, ev in ipairs(events) do
      if type(ev) == "table" then
        local evSeq = finiteNumber(ev.seq)
        if evSeq then
          evSeq = math.floor(evSeq)
          if evSeq > afterSeq then
            afterSeq = evSeq
          end
        end
        enqueueEvent(ev)
      end
    end
  else
    if stopping then
      return
    end
    log.warn("starlink events.since failed", { error = tostring(res) })
  end

  if stopping or queueEmpty() then
    return
  end

  local first = queuePeek()
  local runId = first.runId
  local batch = {}
  local size = #runId + 32
  for i = queueHead, queueTail do
    local item = eventQueue[i]
    local add = #item.encoded + (#batch > 0 and 1 or 0)
    if item.runId ~= runId or size + add > BATCH_BYTES then
      break
    end
    batch[#batch + 1] = item.encoded
    size = size + add
  end
  local body = '{"run_id":' .. json.encode(runId) .. ',"events":[' .. table.concat(batch, ",") .. "]}"

  local postOk, resp = pcall(linkFetch, "POST", "report", body, {
    timeoutMs = REQUEST_TIMEOUT_MS,
  })
  if not postOk then
    if stopping then
      return
    end
    log.warn("starlink report failed", { error = tostring(resp) })
    return
  end
  if not resp.ok then
    return
  end

  local confirmed = {}
  if #resp.text > 0 then
    local decOk, dec = pcall(json.decode, resp.text)
    if decOk and type(dec) == "table" then
      confirmed = dec
    end
  end
  local confRun = nonEmptyString(confirmed.run_id) or runId
  local rawConfSeq = finiteNumber(confirmed.sequence)
  local confSeq = rawConfSeq and math.floor(rawConfSeq) or 0
  while not queueEmpty() do
    local head = queuePeek()
    if head.runId ~= confRun or head.seq > confSeq then
      break
    end
    queuePop()
  end

  pcall(kv.set, KV_AFTER_SEQ, tostring(afterSeq))
end

local function reportLoop()
  while not stopping do
    if not cancellableSleep(reportIntervalMs) then
      break
    end
    flushEventsOnce()
  end
end

local function start(_ctx, config)
  local cfg = type(config) == "table" and config or {}
  baseUrl = trim(cfg.serverUrl):gsub("/+$", "")
  local secretToken = trim(secrets.get("token"))
  authToken = secretToken ~= "" and secretToken or trim(cfg.token)
  if baseUrl == "" or authToken == "" then
    error("starlink: serverUrl and token are required")
  end
  secrets.register(authToken)

  reportIntervalMs = DEFAULT_REPORT_INTERVAL_MS
  local iv = finiteNumber(cfg.reportIntervalMs)
  if iv and iv >= MIN_REPORT_INTERVAL_MS then
    reportIntervalMs = math.floor(iv)
  end

  stopping = false
  afterCall = 0
  afterSeq = 0
  eventQueue = {}
  queueHead = 1
  queueTail = 0
  queueBytes = 0
  activeTimers = {}

  local kvOk, saved = pcall(kv.get, KV_AFTER_SEQ)
  if kvOk and not isNull(saved) then
    local n = finiteNumber(saved)
    if n and n > 0 then
      afterSeq = math.floor(n)
    end
  end

  task.fork(listenLoop)
  task.fork(reportLoop)
  log.info("starlink bridge started", { serverUrl = baseUrl })
end

local function stop()
  stopping = true
  local pendingTimers = activeTimers
  activeTimers = {}
  for timer in pairs(pendingTimers) do
    pcall(function()
      timer:cancel()
    end)
  end
end

return {
  start = start,
  stop = stop,
}
