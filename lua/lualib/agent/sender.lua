-- 0.3's ChannelSender: one delivery and retry policy for every channel. The channel
-- prepares the operations of a send; each one is attempted here under its own
-- timeout, retried with backoff while it is safe to, and the receipts are merged.
local bcn = require "bcn"

local sender = {}

-- 0.3's ChannelRetryPolicy, in milliseconds.
sender.policy = { timeout = 30000, max_attempts = 3, initial_backoff = 250, maximum_backoff = 4000 }

local function detail(kind, message, phase, delivery, retryable)
	return { kind = kind, message = message, phase = phase, delivery = delivery, retryable = retryable }
end

local function within(ms, on_late, fn, ...)
	local args = table.pack(...)
	local done, waiting, result = false, false, nil
	local co = coroutine.running()
	local deadline = bcn.timeout(ms, function()
		if not done then
			done, result = true, table.pack(false, "timeout")
			if waiting then
				waiting = false
				bcn.wakeup(co)
			end
		end
	end)
	if not done then
		bcn.fork(function()
			local r = table.pack(pcall(fn, table.unpack(args, 1, args.n)))
			if not done then
				done, result = true, r
				if waiting then
					waiting = false
					bcn.wakeup(co)
				end
			elseif on_late then
				pcall(on_late, table.unpack(r, 1, r.n))
			end
		end)
		if not done then
			waiting = true
			bcn.wait(co)
		end
	end
	deadline.cancel()
	return table.unpack(result, 1, result.n)
end

-- within runs fn(...) in its own coroutine and returns its pcall results, or false and
-- a timeout once ms have passed, as 0.3's wait_for on the timer.
function sender.within(ms, fn, ...)
	return within(ms, nil, fn, ...)
end

-- failure is 0.3's _error: what went wrong at phase, as an error detail.
local function failure(cause, phase, delivery)
	if type(cause) == "table" then
		return cause
	end
	if cause == "timeout" then
		return detail("channel_timeout", "channel operation timed out", phase, delivery, true)
	end
	return detail("channel_error", tostring(cause), phase, delivery, false)
end

local function copy(t)
	local out = {}
	for k, v in pairs(t) do
		out[k] = v
	end
	return out
end

local function accepted_status(status)
	return status == "confirmed" or status == "queued"
end

-- send(channel, request, policy, on_message) delivers request through channel, a table
-- with prepare(request), part(send_id, index, attempt) and release(send_id) that each
-- return their values or nil and an error detail. It is 0.3's ChannelSender.send and
-- returns the merged receipt.
function sender.send(channel, request, policy, on_message)
	policy = policy or sender.policy
	local records, accepted = {}, {}
	local err, terminal
	local prepared_id, parts
	local release_guard <close> = setmetatable({}, {
		__close = function()
			if prepared_id ~= nil then
				local id = prepared_id
				prepared_id = nil
				pcall(channel.release, channel, id)
			end
		end,
	})
	local ok, first, second = within(policy.timeout, function(late_ok, late_id)
		if late_ok and late_id ~= nil then
			channel:release(late_id)
		end
	end, channel.prepare, channel, request)
	if not ok then
		err = failure(first, "prepare", "not_sent")
		parts = {}
	elseif first == nil then
		err = failure(second, "prepare", "not_sent")
		parts = {}
	else
		prepared_id = first
		parts = second or {}
	end
	if err == nil and #parts == 0 then
		err = detail("channel_error", "channel prepared no delivery operations", "prepare", "not_sent", false)
	end
	for index, part in ipairs(parts) do
		local id = bcn.uuid.v7()
		local attempts = {}
		local uncertain = false
		local backoff = math.min(policy.initial_backoff, policy.maximum_backoff)
		local receipt
		local kind = part.message ~= nil and "message" or "upload"
		for number = 1, policy.max_attempts do
			local attempt = { id = id, number = number, timeout_ms = policy.timeout }
			local called, result, problem = sender.within(policy.timeout, channel.part, channel, prepared_id, index, attempt)
			local cause
			if not called then
				cause = result
			elseif result == nil and problem ~= nil then
				cause = problem
			elseif kind == "message" and result == nil then
				cause = detail("channel_error", "channel send returned no delivery receipt", "send", "unknown", false)
			end
			if cause == nil then
				receipt = result
				err = nil
				attempts[#attempts + 1] = { number = number, status = receipt and receipt.status or "uploaded" }
				break
			end
			err = failure(cause, kind == "upload" and "upload" or "send", kind == "upload" and "not_sent" or "unknown")
			if kind == "upload" then
				err = copy(err)
				err.delivery = "not_sent"
			end
			uncertain = uncertain or err.delivery == "unknown"
			attempts[#attempts + 1] = { number = number, error = err }
			if not err.retryable or (uncertain and not part.idempotent) or number == policy.max_attempts then
				break
			end
			local delay = math.max((err.retry_after or 0) * 1000, math.random() * backoff)
			bcn.sleep(math.ceil(delay))
			backoff = math.min(policy.maximum_backoff, backoff * 2)
		end
		local record = { index = index - 1, id = id, kind = kind, attempts = attempts }
		if receipt ~= nil then
			record.receipt = receipt
		end
		records[#records + 1] = record
		if err ~= nil then
			if uncertain and err.delivery ~= "unknown" then
				err = copy(err)
				err.delivery = "unknown"
			end
			break
		end
		if receipt ~= nil then
			if uncertain and not accepted_status(receipt.status) then
				receipt = copy(receipt)
				receipt.status = "unknown"
			end
			if part.message ~= nil and on_message then
				-- persistence failures must never replay an accepted operation
				on_message { id = id, index = index - 1, message = part.message, receipt = receipt }
			end
			if kind == "message" and accepted_status(receipt.status) then
				accepted[#accepted + 1] = receipt
			elseif not accepted_status(receipt.status) then
				terminal = receipt
				break
			end
		end
	end
	if prepared_id ~= nil then
		local id = prepared_id
		prepared_id = nil
		channel:release(id)
	end
	local last = terminal or accepted[#accepted]
	local metadata = last and copy(last.receipt or {}) or {}
	metadata.parts = records
	local status
	if err ~= nil then
		metadata.error = err
		status = err.delivery == "unknown" and "unknown" or (#accepted > 0 and "partial" or "failed")
	elseif terminal ~= nil then
		status = terminal.status
		if status == "failed" and #accepted > 0 then
			status = "partial"
		end
	elseif #accepted > 0 then
		status = "confirmed"
		for _, item in ipairs(accepted) do
			if item.status == "queued" then
				status = "queued"
			end
		end
	else
		status = "failed"
	end
	if #accepted > 0 and last ~= nil and not (last.provider_message_id or last.provider_receipt_ref) then
		last = accepted[#accepted]
	end
	return {
		status = status,
		provider_message_id = last and last.provider_message_id,
		provider_receipt_ref = last and last.provider_receipt_ref,
		provider_thread_id = last and last.provider_thread_id,
		error = err and err.message or (terminal and terminal.error),
		error_kind = err and err.kind or (terminal and terminal.error_kind),
		receipt = metadata,
	}
end

return sender
