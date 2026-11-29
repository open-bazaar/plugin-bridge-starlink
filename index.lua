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
local FINAL_FLUSH_TIMEOUT_MS = 5000
local LISTEN_TIMEOUT_MS = 90000
local ANNOUNCE_DEADLINE_MS = 60000
local DEFAULT_REPORT_INTERVAL_MS = 1500
local MIN_REPORT_INTERVAL_MS = 250
local KV_CURSOR = "starlink:cursor"

local baseUrl = ""
local authToken = ""
local reportIntervalMs = DEFAULT_REPORT_INTERVAL_MS
local stopping = false
local afterCall = 0
local currentRunId = ""
local confirmedSeq = 0
local fetchedSeq = 0
local queueBytes = 0
local eventQueue = {} -- FIFO queue of { runId, seq, encoded }
local queueHead = 1
local queueTail = 0
local activeTimers = {}
local linkFailed = {} -- [kind] = true while in failed state
local stop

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

local function observeLinkFailure(kind, detail)
  if not linkFailed[kind] then
    linkFailed[kind] = true
    log.warn("starlink.failed", {
      kind = kind,
      serverUrl = baseUrl,
      error = tostring(detail or ""),
    })
  end
end

local function observeLinkRecovered(kind)
  if linkFailed[kind] then
    linkFailed[kind] = nil
    log.info("starlink.recovered", {
      kind = kind,
      serverUrl = baseUrl,
    })
  end
end

local function persistCursor(runId, seq)
  if runId == "" or seq <= 0 then
    return
  end
  pcall(kv.set, KV_CURSOR, json.encode({
    run_id = runId,
    seq = seq,
  }))
end

local function loadSavedCursor(expectedRunId)
  if expectedRunId == "" then
    return 0
  end
  local kvOk, raw = pcall(kv.get, KV_CURSOR)
  if (not kvOk) or type(raw) ~= "string" or raw == "" then
    return 0
  end
  local decOk, parsed = pcall(json.decode, raw)
  if (not decOk) or type(parsed) ~= "table" then
    return 0
  end
  if nonEmptyString(parsed.run_id) ~= expectedRunId then
    return 0
  end
  local n = finiteNumber(parsed.seq)
  if n and n > 0 then
    return math.floor(n)
  end
  return 0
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

local function cancelActiveTimers()
  local pendingTimers = activeTimers
  activeTimers = {}
  for timer in pairs(pendingTimers) do
    pcall(function()
      timer:cancel()
    end)
  end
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
    return {
      ok = false,
      rejected = true,
      status = 401,
      text = text,
      error = "starlink: server rejected token at " .. baseUrl,
    }
  end
  if not res.ok then
    return { ok = false, rejected = false, status = res.status, text = text }
  end
  return { ok = true, rejected = false, status = res.status, text = text }
end

local function classifyRemoteCallError(errObj)
  local msg = tostring(errObj or "")
  local lower = msg:lower()
  if lower:find("method_not_found", 1, true)
    or lower:find("unknown control method", 1, true)
    or lower:find("not permitted", 1, true)
    or lower:find("not allowed", 1, true)
    or lower:find("forbidden", 1, true)
  then
    return "LookupError", msg
  end
  if lower:find("deadline exceeded", 1, true) or lower:find("timeout", 1, true) or lower:find("timed out", 1, true) then
    return "TimeoutError", msg
  end
  if lower:find("invalid_", 1, true) or lower:find("requires ", 1, true) then
    return "ValueError", msg
  end
  return "Error", msg
end

local function validateRemoteCall(call)
  if type(call) ~= "table" then
    return nil, nil, nil, "call must be an object"
  end
  local rawNum = finiteNumber(call.number)
  if rawNum == nil or rawNum < 1 or math.floor(rawNum) ~= rawNum then
    return nil, nil, nil, "call.number must be a positive integer"
  end
  if type(call.request) ~= "table" then
    return nil, nil, nil, "call.request must be an object"
  end
  local method = nonEmptyString(call.request.method)
  if not method then
    return nil, nil, nil, "call.request.method must be a non-empty string"
  end
  local params = call.request.params
  if isNull(params) then
    params = {}
  elseif type(params) ~= "table" then
    return nil, nil, nil, "call.request.params must be an object"
  end
  return math.floor(rawNum), method, params, nil
end

local function handleServerCall(call)
  if stopping then
    return
  end
  local num, method, params, valErr = validateRemoteCall(call)
  if valErr ~= nil then
    log.warn("starlink ignoring malformed remote call", { error = valErr })
    return
  end

  local payloadObj
  local ok, result = pcall(api.call, method, params)
  if stopping then
    return
  end
  if ok then
    payloadObj = { ok = true, result = result }
  else
    local errType, errMsg = classifyRemoteCallError(result)
    payloadObj = {
      ok = false,
      error = { type = errType, message = errMsg },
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
    local remaining = math.max(1, deadline - nowMs())
    local fetchOk, res = pcall(linkFetch, "PUT", "announce/" .. tostring(num), body, {
      timeoutMs = math.min(REQUEST_TIMEOUT_MS, remaining),
    })
    if stopping then
      return
    end
    if not fetchOk then
      observeLinkFailure("announce", res)
      log.warn("starlink announce transport error, retrying", {
        call = num,
        error = tostring(res),
        backoff = backoff,
      })
    elseif res.rejected then
      observeLinkFailure("announce", res.error)
      log.error("starlink token rejected during announce; stopping bridge", {
        call = num,
        error = res.error,
      })
      stopping = true
      cancelActiveTimers()
      error(res.error)
    elseif res.ok then
      observeLinkRecovered("announce")
      return
    else
      observeLinkFailure("announce", "HTTP " .. tostring(res.status))
      log.warn("starlink announce non-2xx, retrying", {
        call = num,
        status = res.status,
        backoff = backoff,
      })
    end
    local sleepMs = math.min(backoff, math.max(0, deadline - nowMs()))
    if sleepMs <= 0 or not cancellableSleep(sleepMs) then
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
      observeLinkFailure("listen", res)
      log.warn("starlink listen error", { error = tostring(res), backoff = backoff })
      if not cancellableSleep(backoff) then
        break
      end
      backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
    elseif res.rejected then
      observeLinkFailure("listen", res.error)
      log.error("starlink token rejected during listen; stopping bridge", { error = res.error })
      stopping = true
      cancelActiveTimers()
      error(res.error)
    elseif not res.ok then
      observeLinkFailure("listen", "HTTP " .. tostring(res.status))
      log.warn("starlink listen non-2xx", { status = res.status })
      if not cancellableSleep(backoff) then
        break
      end
      backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
    else
      local decOk, parsed
      if #res.text > 0 then
        decOk, parsed = pcall(json.decode, res.text)
      else
        decOk, parsed = true, {}
      end
      if not decOk then
        observeLinkFailure("listen", "invalid json: " .. tostring(parsed))
        log.warn("starlink listen invalid json", { error = tostring(parsed), backoff = backoff })
        if not cancellableSleep(backoff) then
          break
        end
        backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
      else
        observeLinkRecovered("listen")
        local madeProgress = false
        local hadCalls = false
        if type(parsed) == "table" and type(parsed.calls) == "table" and #parsed.calls > 0 then
          hadCalls = true
          for _, call in ipairs(parsed.calls) do
            local callNum, _, _, valErr = validateRemoteCall(call)
            if valErr ~= nil then
              -- Advance past validly numbered malformed calls so servers retaining calls > after
              -- do not replay the same rejected entry in a tight loop.
              if type(call) == "table" then
                local rawNum = finiteNumber(call.number)
                if rawNum ~= nil and rawNum >= 1 and math.floor(rawNum) == rawNum then
                  local safeNum = math.floor(rawNum)
                  if safeNum > afterCall then
                    afterCall = safeNum
                    madeProgress = true
                  end
                end
              end
              log.warn("starlink skipping malformed call entry", { error = valErr })
            else
              if callNum > afterCall then
                afterCall = callNum
                madeProgress = true
              end
              task.fork(handleServerCall, call)
            end
          end
        end
        if hadCalls and not madeProgress then
          if not cancellableSleep(backoff) then
            break
          end
          backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
        else
          backoff = FIRST_BACKOFF_MS
        end
      end
    end
  end
end

local function encodeEvent(ev)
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
  local agentId = stringOrEmpty(ev.agentId)
  local actorId = stringOrEmpty(ev.actorId)
  local pluginId = stringOrEmpty(ev.pluginId)
  local payload = type(ev.payload) == "table" and ev.payload or {}

  local encoded = json.encode({
    sequence = seq,
    run_id = runId,
    event_type = eventType,
    agent_id = agentId,
    actor_id = actorId,
    plugin_id = pluginId,
    payload = payload,
    created_at = createdAt,
  })
  if #encoded + 64 > BATCH_BYTES then
    encoded = json.encode({
      sequence = seq,
      run_id = runId,
      event_type = eventType,
      agent_id = agentId,
      actor_id = actorId,
      plugin_id = pluginId,
      payload = { omitted = #encoded },
      created_at = createdAt,
    })
  end
  return { runId = runId, seq = seq, encoded = encoded }
end

local function pullEventsIntoQueue(allowDuringStop)
  if (stopping and not allowDuringStop) or queueBytes >= BATCH_BYTES then
    return
  end
  local sinceOk, res = pcall(api.call, "events.since", { afterSeq = fetchedSeq })
  if not sinceOk then
    if not stopping then
      log.warn("starlink events.since failed", { error = tostring(res) })
    end
    return
  end
  local events = (type(res) == "table" and type(res.events) == "table") and res.events or {}
  for _, ev in ipairs(events) do
    if type(ev) == "table" then
      local item = encodeEvent(ev)
      if item.runId ~= "" and item.runId ~= currentRunId then
        currentRunId = item.runId
        confirmedSeq = loadSavedCursor(currentRunId)
      end
      if item.seq <= confirmedSeq then
        if item.seq > fetchedSeq then
          fetchedSeq = item.seq
        end
      else
        -- Never drop older unconfirmed events: stop pulling once the bounded 512 KiB buffer
        -- is full so unpulled events remain safely in the host log for the next flush cycle.
        if (not queueEmpty()) and (queueBytes + #item.encoded > BATCH_BYTES) then
          break
        end
        if #item.encoded <= BATCH_BYTES then
          queuePush(item)
        end
        if item.seq > fetchedSeq then
          fetchedSeq = item.seq
        end
      end
    end
  end
end

local function flushEventsOnce(opts)
  local finalFlush = type(opts) == "table" and opts.finalFlush == true
  if stopping and not finalFlush then
    return true, false, false
  end
  pullEventsIntoQueue(finalFlush)
  if (stopping and not finalFlush) or queueEmpty() then
    return true, false, false
  end

  local first = queuePeek()
  local runId = first.runId
  local batch = {}
  local size = #runId + 32
  for i = queueHead, queueTail do
    local item = eventQueue[i]
    local add = #item.encoded + (#batch > 0 and 1 or 0)
    if item.runId ~= runId or (#batch > 0 and size + add > BATCH_BYTES) then
      break
    end
    batch[#batch + 1] = item.encoded
    size = size + add
  end
  local body = '{"run_id":' .. json.encode(runId) .. ',"events":[' .. table.concat(batch, ",") .. "]}"

  local reqTimeout = REQUEST_TIMEOUT_MS
  if type(opts) == "table" and type(opts.timeoutMs) == "number" and opts.timeoutMs > 0 then
    reqTimeout = opts.timeoutMs
  end
  local postOk, resp = pcall(linkFetch, "POST", "report", body, {
    timeoutMs = reqTimeout,
  })
  if stopping and not finalFlush then
    return true, false
  end
  if not postOk then
    observeLinkFailure("report", resp)
    log.warn("starlink report failed", { error = tostring(resp) })
    return false, false
  end
  if resp.rejected then
    observeLinkFailure("report", resp.error)
    log.error("starlink token rejected during report; stopping bridge", { error = resp.error })
    stopping = true
    cancelActiveTimers()
    if not finalFlush then
      error(resp.error)
    end
    return false, false
  end
  if not resp.ok then
    observeLinkFailure("report", "HTTP " .. tostring(resp.status))
    log.warn("starlink report non-2xx", { status = resp.status })
    return false, false
  end

  if #resp.text == 0 then
    observeLinkFailure("report", "empty acknowledgement body")
    log.warn("starlink report returned empty acknowledgement body")
    return false, false
  end
  local decOk, confirmed = pcall(json.decode, resp.text)
  if (not decOk) or type(confirmed) ~= "table" then
    observeLinkFailure("report", "invalid JSON acknowledgement")
    log.warn("starlink report returned invalid JSON acknowledgement")
    return false, false
  end
  local rawConfSeq = finiteNumber(confirmed.sequence)
  if rawConfSeq == nil then
    observeLinkFailure("report", "acknowledgement missing numeric sequence")
    log.warn("starlink report acknowledgement missing numeric sequence")
    return false, false
  end
  local confRun = nonEmptyString(confirmed.run_id) or runId
  local confSeq = math.floor(rawConfSeq)

  local popped = 0
  local highestConfirmed = confirmedSeq
  while not queueEmpty() do
    local head = queuePeek()
    if head.runId ~= confRun or head.seq > confSeq then
      break
    end
    queuePop()
    popped = popped + 1
    if head.seq > highestConfirmed then
      highestConfirmed = head.seq
    end
  end

  if popped == 0 then
    observeLinkFailure("report", "acknowledgement did not advance queue")
    log.warn("starlink report acknowledgement did not advance queue", {
      runId = runId,
      confRun = confRun,
      confSeq = confSeq,
    })
    return false, false
  end

  observeLinkRecovered("report")
  if highestConfirmed > confirmedSeq then
    confirmedSeq = highestConfirmed
    if confRun ~= "" then
      currentRunId = confRun
    end
    persistCursor(currentRunId, confirmedSeq)
  end
  return true, not queueEmpty(), true
end

local function reportLoop()
  local backoff = FIRST_BACKOFF_MS
  local hasMore = false
  while not stopping do
    if not hasMore then
      if not cancellableSleep(reportIntervalMs) then
        break
      end
    end
    local ok, moreQueued = flushEventsOnce()
    if stopping then
      break
    end
    if ok then
      backoff = FIRST_BACKOFF_MS
      hasMore = moreQueued
    else
      hasMore = false
      if not cancellableSleep(backoff) then
        break
      end
      backoff = math.min(backoff * 2, LAST_BACKOFF_MS)
    end
  end
end

local function start(_ctx, config)
  local cfg = type(config) == "table" and config or {}
  local rawServerUrl = trim(cfg.serverUrl)
  local rawServer = trim(cfg.server)
  if rawServerUrl ~= "" then
    baseUrl = rawServerUrl:gsub("/+$", "")
  elseif rawServer ~= "" then
    local normalized = rawServer:gsub("/+$", "")
    if not normalized:match("/starlink/v1$") then
      normalized = normalized .. "/starlink/v1"
    end
    baseUrl = normalized
  else
    baseUrl = ""
  end
  local secretToken = trim(secrets.get("token"))
  authToken = secretToken ~= "" and secretToken or trim(cfg.token)
  if baseUrl == "" or authToken == "" then
    error("starlink: server (or serverUrl) and token are required")
  end
  secrets.register(authToken)

  reportIntervalMs = DEFAULT_REPORT_INTERVAL_MS
  local iv = finiteNumber(cfg.reportIntervalMs)
  if iv and iv >= MIN_REPORT_INTERVAL_MS then
    reportIntervalMs = math.floor(iv)
  end

  stopping = false
  afterCall = 0
  currentRunId = ""
  confirmedSeq = 0
  fetchedSeq = 0
  eventQueue = {}
  queueHead = 1
  queueTail = 0
  queueBytes = 0
  activeTimers = {}
  linkFailed = {}

  -- 0.3 I18 parity: bind persisted event cursor strictly to the active run_id so a
  -- node restart (new run_id, EventBus seq reset to 1) never skips early events.
  local infoOk, info = pcall(api.call, "node.info", {})
  if infoOk and type(info) == "table" then
    currentRunId = nonEmptyString(info.runId) or ""
  end
  if currentRunId ~= "" then
    local savedSeq = loadSavedCursor(currentRunId)
    if savedSeq > 0 then
      confirmedSeq = savedSeq
      fetchedSeq = savedSeq
    end
  end

  task.fork(listenLoop)
  task.fork(reportLoop)
  log.info("starlink bridge started", { serverUrl = baseUrl, runId = currentRunId })
end

stop = function()
  stopping = true
  cancelActiveTimers()
  if baseUrl == "" or authToken == "" then
    return
  end
  -- 0.3 SL-H2 parity: perform a bounded best-effort flush on stop so node.stopped
  -- (published by host right before bridge.stop()) is reported to Starlink before exit.
  for _ = 1, 4 do
    local ok, more, sent = flushEventsOnce({ finalFlush = true, timeoutMs = FINAL_FLUSH_TIMEOUT_MS })
    if (not ok) or ((not more) and (not sent)) then
      break
    end
  end
end

return {
  start = start,
  stop = stop,
}
