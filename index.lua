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
local audit = require("bazaar.audit")
local secrets = require("bazaar.secrets")
local kv = require("bazaar.kv")
local api = require("bazaar.api")

local BATCH_BYTES = 512 * 1024
local MAX_BODY_BYTES = 1024 * 1024
local FIRST_BACKOFF_MS = 1000
local LAST_BACKOFF_MS = 60000
-- 0.3 parity (contrib-starlink/link.py & calls.py, F106/F107):
-- non-listen requests time out at 10s, listen holds 25s + 5s grace = 30s,
-- and remote call execution + announce share one 60s deadline from call receipt.
local REQUEST_TIMEOUT_MS = 10000
local FINAL_FLUSH_TIMEOUT_MS = 5000
local HOLD_MS = 25000
local GRACE_MS = 5000
local LISTEN_TIMEOUT_MS = HOLD_MS + GRACE_MS
local ANSWER_DEADLINE_MS = 60000
local REPORT_POLL_INTERVAL_MS = 200
local KV_CURSOR = "starlink:cursor"

local baseUrl = ""
local authToken = ""
local stopping = false
local afterCall = 0
local currentRunId = ""
local confirmedSeq = 0
local fetchedSeq = 0
local queueBytes = 0
local droppedEvents = 0
local eventQueue = {} -- FIFO queue of { runId, seq, encoded }
local queueHead = 1
local queueTail = 0
local activeTimers = {}
local backoffWaiters = {}
local sharedBackoffMs = FIRST_BACKOFF_MS
local linkThrough = false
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

local function exactInteger(v)
  if type(v) ~= "number" then
    return nil
  end
  if v ~= v or v == math.huge or v == -math.huge then
    return nil
  end
  if math.floor(v) ~= v then
    return nil
  end
  return v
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

local function wakeBackoffWaiters()
  local waiters = backoffWaiters
  backoffWaiters = {}
  for timer in pairs(waiters) do
    pcall(function()
      timer:cancel()
    end)
  end
end

local function observeLinkFailure(kind, errKind, detail)
  linkThrough = false
  if not linkFailed[kind] then
    linkFailed[kind] = true
    local msg = tostring(detail or "")
    -- 0.3 parity (contrib-starlink/link.py:84-99, F110): emit structured starlink.failed audit event
    -- so Bazaar Server receives failure history once connectivity recovers.
    pcall(audit.emit, "starlink.failed", {
      request = kind,
      server = baseUrl,
    }, {
      level = "error",
      error = {
        kind = nonEmptyString(errKind) or "error",
        message = msg,
      },
    })
    log.warn("starlink.failed", {
      request = kind,
      server = baseUrl,
      error = msg,
    })
  end
end

local function observeLinkRecovered(kind)
  -- 0.3 parity (contrib-starlink/link.py:180-187, F107): any request getting through resets shared
  -- backoff immediately and wakes all tasks waiting on backoff.
  sharedBackoffMs = FIRST_BACKOFF_MS
  linkThrough = true
  wakeBackoffWaiters()
  if linkFailed[kind] then
    linkFailed[kind] = nil
    pcall(audit.emit, "starlink.recovered", {
      request = kind,
    }, {
      level = "info",
    })
    log.info("starlink.recovered", {
      request = kind,
      server = baseUrl,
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
  local n = exactInteger(parsed.seq)
  if n and n > 0 then
    return n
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
  backoffWaiters = {}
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

-- 0.3 parity (contrib-starlink/link.py:200-209, F107): shared backoff across listen/announce/report,
-- waking immediately whenever any request succeeds.
local function sharedBackOff(maxMs)
  if stopping then
    return false
  end
  local delay = sharedBackoffMs
  sharedBackoffMs = math.min(delay * 2, LAST_BACKOFF_MS)
  if type(maxMs) == "number" then
    delay = math.min(delay, maxMs)
  end
  if delay <= 0 or linkThrough then
    return not stopping
  end
  local createOk, created = pcall(timers.create, clampDelayMs(delay))
  if not createOk or created == nil then
    return false
  end
  local timer <close> = created
  activeTimers[timer] = true
  backoffWaiters[timer] = true
  pcall(function()
    timer:wait()
  end)
  backoffWaiters[timer] = nil
  activeTimers[timer] = nil
  return not stopping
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
    or lower:find("not approved", 1, true)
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
  local rawNum = exactInteger(call.number)
  if rawNum == nil or rawNum < 1 then
    return nil, nil, nil, "call.number must be a positive integer"
  end
  if type(call.request) ~= "table" then
    return nil, nil, nil, "call.request must be an object"
  end
  local rawMethod = nonEmptyString(call.request.method)
  if not rawMethod then
    return nil, nil, nil, "call.request.method must be a non-empty string"
  end
  local rawService = nonEmptyString(call.request.service)
  local method = rawService and (rawService .. "." .. rawMethod) or rawMethod
  local params = {}
  if not isNull(call.request.params) then
    if type(call.request.params) ~= "table" then
      return nil, nil, nil, "call.request.params must be an object"
    end
    params = call.request.params
  else
    if type(call.request.args) == "table" and type(call.request.args[1]) == "table" then
      for k, v in pairs(call.request.args[1]) do
        params[k] = v
      end
    end
    if type(call.request.kwargs) == "table" then
      for k, v in pairs(call.request.kwargs) do
        params[k] = v
      end
    end
  end
  return rawNum, method, params, nil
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

  -- 0.3 parity (contrib-starlink/calls.py:60-91, F106): record takenMs BEFORE api.call,
  -- bound api.call itself to ANSWER_DEADLINE_MS (60s), and share that exact deadline for announce retries.
  local takenMs = nowMs()
  local deadline = takenMs + ANSWER_DEADLINE_MS

  local payloadObj
  local ok, result = pcall(api.call, method, params, { timeoutMs = ANSWER_DEADLINE_MS })
  if stopping then
    return
  end
  if ok then
    payloadObj = { kind = "result", value = (result ~= nil) and result or json.null }
  else
    local errType, errMsg = classifyRemoteCallError(result)
    if errType == "TimeoutError" then
      errMsg = "the node did not answer within " .. tostring(math.floor(ANSWER_DEADLINE_MS / 1000)) .. " seconds"
    end
    payloadObj = {
      kind = "error",
      type = errType,
      message = errMsg,
    }
  end

  local body = json.encode(payloadObj)
  if #body > MAX_BODY_BYTES then
    body = json.encode({
      kind = "error",
      type = "ResultTooLarge",
      message = "the answer is " .. tostring(#body) .. " bytes, more than the server takes",
    })
  end

  while (not stopping) and nowMs() < deadline do
    local remaining = math.max(1, deadline - nowMs())
    local fetchOk, res = pcall(linkFetch, "PUT", "announce/" .. tostring(num), body, {
      timeoutMs = math.min(REQUEST_TIMEOUT_MS, remaining),
    })
    if stopping then
      return
    end
    if not fetchOk then
      observeLinkFailure("announce", "transport", res)
      log.warn("starlink announce transport error, retrying", {
        call = num,
        error = tostring(res),
      })
    elseif res.rejected then
      observeLinkFailure("announce", "http", res.error)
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
      observeLinkFailure("announce", "http", tostring(res.status))
      log.warn("starlink announce non-2xx, retrying", {
        call = num,
        status = res.status,
      })
    end
    local remAfter = math.max(0, deadline - nowMs())
    if remAfter <= 0 or not sharedBackOff(remAfter) then
      return
    end
  end
end

local function listenLoop()
  while not stopping do
    local ok, res = pcall(linkFetch, "GET", "listen?after=" .. tostring(afterCall), nil, {
      timeoutMs = LISTEN_TIMEOUT_MS,
    })
    if stopping then
      break
    end
    if not ok then
      observeLinkFailure("listen", "transport", res)
      log.warn("starlink listen error", { error = tostring(res) })
      if not sharedBackOff() then
        break
      end
    elseif res.rejected then
      observeLinkFailure("listen", "http", res.error)
      log.error("starlink token rejected during listen; stopping bridge", { error = res.error })
      stopping = true
      cancelActiveTimers()
      error(res.error)
    elseif not res.ok then
      observeLinkFailure("listen", "http", tostring(res.status))
      log.warn("starlink listen non-2xx", { status = res.status })
      if not sharedBackOff() then
        break
      end
    else
      local decOk, parsed
      if #res.text > 0 then
        decOk, parsed = pcall(json.decode, res.text)
      else
        decOk, parsed = true, {}
      end
      if not decOk then
        observeLinkFailure("listen", "decode", "invalid json: " .. tostring(parsed))
        log.warn("starlink listen invalid json", { error = tostring(parsed) })
        if not sharedBackOff() then
          break
        end
      else
        observeLinkRecovered("listen")
        local madeProgress = false
        local hadCalls = false
        if type(parsed) == "table" and type(parsed.calls) == "table" and #parsed.calls > 0 then
          hadCalls = true
          for _, call in ipairs(parsed.calls) do
            local callNum, _, _, valErr = validateRemoteCall(call)
            if valErr ~= nil then
              if type(call) == "table" then
                local safeNum = exactInteger(call.number)
                if safeNum ~= nil and safeNum >= 1 and safeNum > afterCall then
                  afterCall = safeNum
                  madeProgress = true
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
          if not sharedBackOff() then
            break
          end
        end
      end
    end
  end
end

local function envelopeSize(runId)
  return #('{"run_id":' .. json.encode(runId) .. ',"events":[]}')
end

local function buildAuditContext(ev)
  local src = type(ev.context) == "table" and ev.context or {}
  local agentId = nonEmptyString(src.agent_id)
    or nonEmptyString(src.agentId)
    or nonEmptyString(ev.agentId)
    or "node"
  local ctx = {
    agent_id = agentId,
  }
  local fields = {
    { "channel", "channel" },
    { "connection", "connection" },
    { "harness", "harness" },
    { "target_kind", "targetKind" },
    { "thread_id", "threadId" },
    { "message_id", "messageId" },
    { "sender_id", "senderId" },
    { "session_id", "sessionId" },
    { "turn_id", "turnId" },
    { "call_id", "callId" },
    { "provider_session_id", "providerSessionId" },
    { "provider_turn_id", "providerTurnId" },
  }
  for _, pair in ipairs(fields) do
    local snake, camel = pair[1], pair[2]
    local val = nonEmptyString(src[snake]) or nonEmptyString(src[camel])
    if val ~= nil then
      ctx[snake] = val
    end
  end
  return ctx
end

local function encodeAuditEnvelope(ev, payload)
  local runId = stringOrEmpty(ev.runId)
  local rawSeq = finiteNumber(ev.seq)
  local seq = rawSeq and math.floor(rawSeq) or 0
  local now = time.nowMs()
  local occurredAtMs = finiteNumber(ev.occurredAtMs) or finiteNumber(ev.createdAt) or now
  occurredAtMs = math.floor(occurredAtMs)
  local observedAtMs = finiteNumber(ev.observedAtMs) or occurredAtMs
  observedAtMs = math.floor(observedAtMs)
  local monotonicNs = finiteNumber(ev.monotonicNs)
  if monotonicNs == nil then
    monotonicNs = (type(time.monotonicNs) == "function" and finiteNumber(time.monotonicNs())) or 0
  end
  monotonicNs = math.floor(monotonicNs)

  local evId = nonEmptyString(ev.id) or (runId .. ":" .. tostring(seq))
  local eventName = nonEmptyString(ev.type) or "node.event"
  local out = {
    id = evId,
    run_id = runId,
    sequence = seq,
    event_name = eventName,
    occurred_at_ms = occurredAtMs,
    observed_at_ms = observedAtMs,
    monotonic_ns = monotonicNs,
    context = buildAuditContext(ev),
    payload = (payload ~= nil) and payload or {},
  }
  local hasErr = type(ev.error) == "table" or stringOrEmpty(ev.level):lower() == "error"
  if hasErr then
    out.level = "error"
    local errTbl = type(ev.error) == "table" and ev.error or {}
    local errObj = {
      kind = nonEmptyString(errTbl.kind) or "error",
    }
    local errMsg = nonEmptyString(errTbl.message)
    if errMsg ~= nil then
      errObj.message = errMsg
    end
    out.error = errObj
  else
    out.level = "info"
  end
  return json.encode(out), runId, seq
end

local function encodeEvent(ev)
  local payload = ev.payload
  if isNull(payload) then
    payload = {}
  end
  local encoded, runId, seq = encodeAuditEnvelope(ev, payload)
  local envLen = envelopeSize(runId)
  if envLen + #encoded > BATCH_BYTES then
    local payloadLen = #json.encode(payload)
    encoded = encodeAuditEnvelope(ev, { omitted = payloadLen })
  end
  return { runId = runId, seq = seq, encoded = encoded, envLen = envLen }
end

local function pullEventsIntoQueue(allowDuringStop)
  if stopping and not allowDuringStop then
    return
  end
  -- 0.3 parity (contrib-starlink/reports.py:43-61, F108): always pull host events to track ring gaps
  -- and count any events dropped when the 512 KiB outgoing queue is full.
  while not (stopping and not allowDuringStop) do
    local sinceOk, res = pcall(api.call, "events.since", { afterSeq = fetchedSeq })
    if not sinceOk then
      if not stopping then
        log.warn("starlink events.since failed", { error = tostring(res) })
      end
      return
    end
    if type(res) ~= "table" then
      return
    end
    if type(res.dropped) == "number" and res.dropped > 0 then
      droppedEvents = droppedEvents + math.floor(res.dropped)
    elseif res.gap == true and type(res.oldestSeq) == "number" and res.oldestSeq > fetchedSeq + 1 then
      droppedEvents = droppedEvents + math.floor(res.oldestSeq - fetchedSeq - 1)
    end
    local events = type(res.events) == "table" and res.events or {}
    if #events == 0 then
      return
    end
    local advanced = false
    for _, ev in ipairs(events) do
      if type(ev) == "table" then
        local item = encodeEvent(ev)
        if item.runId ~= "" and item.runId ~= currentRunId then
          currentRunId = item.runId
          confirmedSeq = loadSavedCursor(currentRunId)
        end
        if item.seq > fetchedSeq then
          fetchedSeq = item.seq
          advanced = true
        end
        if item.seq > confirmedSeq then
          if item.envLen + #item.encoded > BATCH_BYTES or queueBytes + #item.encoded > BATCH_BYTES then
            droppedEvents = droppedEvents + 1
          else
            queuePush(item)
          end
        end
      end
    end
    if not advanced or #events < 200 then
      return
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
  local envelope = '{"run_id":' .. json.encode(runId) .. ',"events":[]}'
  local batch = {}
  local size = #envelope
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
    return true, false, false
  end
  if not postOk then
    observeLinkFailure("report", "transport", resp)
    log.warn("starlink report failed", { error = tostring(resp) })
    return false, false, false
  end
  if resp.rejected then
    observeLinkFailure("report", "http", resp.error)
    log.error("starlink token rejected during report; stopping bridge", { error = resp.error })
    stopping = true
    cancelActiveTimers()
    if not finalFlush then
      error(resp.error)
    end
    return false, false, false
  end
  if not resp.ok then
    observeLinkFailure("report", "http", tostring(resp.status))
    log.warn("starlink report non-2xx", { status = resp.status })
    return false, false, false
  end

  if #resp.text == 0 then
    observeLinkFailure("report", "protocol", "empty acknowledgement body")
    log.warn("starlink report returned empty acknowledgement body")
    return false, false, false
  end
  local decOk, confirmed = pcall(json.decode, resp.text)
  if (not decOk) or type(confirmed) ~= "table" then
    observeLinkFailure("report", "protocol", "invalid JSON acknowledgement")
    log.warn("starlink report returned invalid JSON acknowledgement")
    return false, false, false
  end
  -- 0.3 parity (contrib-starlink/reports.py:24-26, 87-92, F109): strictly require non-empty
  -- string run_id AND exact integer sequence before releasing any pending events.
  local confRun = nonEmptyString(confirmed.run_id)
  local confSeq = exactInteger(confirmed.sequence)
  if confRun == nil or confSeq == nil then
    observeLinkFailure("report", "protocol", "acknowledgement requires string run_id and integer sequence")
    log.warn("starlink report acknowledgement missing valid run_id or integer sequence", {
      hasRunId = confRun ~= nil,
      sequenceType = type(confirmed.sequence),
    })
    return false, false, false
  end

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
    observeLinkFailure("report", "protocol", "acknowledgement did not advance queue")
    log.warn("starlink report acknowledgement did not advance queue", {
      runId = runId,
      confRun = confRun,
      confSeq = confSeq,
    })
    return false, false, false
  end

  observeLinkRecovered("report")
  if highestConfirmed > confirmedSeq then
    confirmedSeq = highestConfirmed
    currentRunId = confRun
    persistCursor(currentRunId, confirmedSeq)
  end
  if droppedEvents > 0 then
    log.warn(tostring(droppedEvents) .. " audit events were dropped while the server did not take them", {
      dropped = droppedEvents,
    })
    droppedEvents = 0
  end
  return true, not queueEmpty(), true
end

local function reportLoop()
  local hasMore = false
  while not stopping do
    if not hasMore then
      if not cancellableSleep(REPORT_POLL_INTERVAL_MS) then
        break
      end
    end
    local ok, moreQueued = flushEventsOnce()
    if stopping then
      break
    end
    if ok then
      hasMore = moreQueued
    else
      hasMore = false
      if not sharedBackOff() then
        break
      end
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

  stopping = false
  afterCall = 0
  currentRunId = ""
  confirmedSeq = 0
  fetchedSeq = 0
  eventQueue = {}
  queueHead = 1
  queueTail = 0
  queueBytes = 0
  droppedEvents = 0
  activeTimers = {}
  backoffWaiters = {}
  sharedBackoffMs = FIRST_BACKOFF_MS
  linkThrough = false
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
