-- spacenet.http: Go-native HTTP/1.1, HTTP/2, HTTPS, SSE, and WebSocket library.
local spacenet <const> = require "spacenet"
local driver <const> = require "spacenet.http.driver"

local assert <const> = assert
local coroutine_running <const> = coroutine.running
local coroutine_status <const> = coroutine.status
local debug_traceback <const> = debug.traceback
local pairs <const> = pairs
local setmetatable <const> = setmetatable
local table_concat <const> = table.concat
local table_create <const> = table.create
local tostring <const> = tostring
local type <const> = type
local xpcall <const> = xpcall

local op_seq = 0
local pending_ops = {}
local pending_ok = {}
local pending_val = {}
local pending_err = {}
local pending_extra = {}
local servers = {}
local exchanges = {}

local function next_op_id()
	op_seq = op_seq + 1
	return op_seq
end

local function wait_op(op_id, co)
	while pending_ok[op_id] == nil do
		spacenet.wait(co)
	end
	local ok = pending_ok[op_id]
	local val = pending_val[op_id]
	local err = pending_err[op_id]
	local extra = pending_extra[op_id]
	pending_ops[op_id] = nil
	pending_ok[op_id] = nil
	pending_val[op_id] = nil
	pending_err[op_id] = nil
	pending_extra[op_id] = nil
	return ok, val, err, extra
end

local function await_op(start_fn, ...)
	local op_id = next_op_id()
	local co = coroutine_running()
	pending_ops[op_id] = co
	local ok, imm_err = start_fn(op_id, ...)
	if not ok then
		pending_ops[op_id] = nil
		return false, nil, imm_err, nil, false
	end
	local rok, val, err, extra = wait_op(op_id, co)
	return rok, val, err, extra, true
end

local function await_id_op(start_fn, target_id, ...)
	local op_id = next_op_id()
	local co = coroutine_running()
	pending_ops[op_id] = co
	local ok, imm_err = start_fn(target_id, op_id, ...)
	if not ok then
		pending_ops[op_id] = nil
		return false, nil, imm_err, nil, false
	end
	local rok, val, err, extra = wait_op(op_id, co)
	return rok, val, err, extra, true
end

local function await_imm_op(start_fn, target_id, ...)
	local op_id = next_op_id()
	local co = coroutine_running()
	pending_ops[op_id] = co
	local ok, imm, val = start_fn(target_id, op_id, ...)
	if not ok then
		pending_ops[op_id] = nil
		return false, nil, val or imm
	end
	if imm then
		pending_ops[op_id] = nil
		return true, val, nil, true
	end
	local rok, rval, rerr = wait_op(op_id, co)
	return rok, rval, rerr
end

-- Forward declarations for metatables.
local StreamResponse <const> = {}
StreamResponse.__index = StreamResponse

local WebSocket <const> = {}
WebSocket.__index = WebSocket

local Server <const> = {}
Server.__index = Server

local Request <const> = {}
Request.__index = Request

local Response <const> = {}
Response.__index = Response

local function cleanup_orphan_val(val)
	if type(val) == "table" then
		if val._stream_id then
			driver.resp_close(val._stream_id)
		elseif val.id and val.subprotocol ~= nil then
			driver.ws_close_now(val.id)
		end
	end
end

local function notify_exchange_closed(exchange_id)
	local res = exchanges[exchange_id]
	if res then
		res._closed = true
		local cb = res._on_close
		if cb then
			res._on_close = nil
			spacenet.fork(cb)
		end
	end
end

local function start_exchange_op(start_fn, exchange_id, ...)
	local op_id = next_op_id()
	local started, imm_err = start_fn(exchange_id, op_id, ...)
	if not started then
		if imm_err == "http exchange closed" then
			notify_exchange_closed(exchange_id)
		end
		return nil, nil, imm_err
	end
	local co = coroutine_running()
	pending_ops[op_id] = co
	return op_id, co
end

function Response:__close()
	local id = self._exchange_id
	if exchanges[id] then
		if not self._closed and not self._upgraded then
			self._sent = true
			driver.res_abort(id, 503, "service unavailable")
			notify_exchange_closed(id)
		end
		exchanges[id] = nil
	end
end

local function dispatch_http_event(_, _, kind, a, b, c, d, e)
	if kind == "op" then
		local op_id, ok, val, err, extra = a, b, c, d, e
		local co = pending_ops[op_id]
		if co == nil or coroutine_status(co) == "dead" then
			pending_ops[op_id] = nil
			if ok then
				cleanup_orphan_val(val)
			end
			return
		end
		pending_ok[op_id] = ok
		pending_val[op_id] = val
		pending_err[op_id] = err
		pending_extra[op_id] = extra
		spacenet.wakeup(co)
	elseif kind == "req" then
		local server_id, exchange_id, req_tbl = a, b, c
		local handler = servers[server_id]
		if not handler then
			driver.res_abort(exchange_id, 503, "server closed")
			return
		end
		local req = setmetatable(req_tbl, Request)
		req._exchange_id = exchange_id
		local res = table_create(0, 7)
		res._exchange_id = exchange_id
		res._headers = {}
		res._sent = false
		res._streaming = false
		res._upgraded = false
		res._closed = false
		res._on_close = nil
		setmetatable(res, Response)
		exchanges[exchange_id] = res
		spacenet.fork(function()
			local _guard <close> = res
			local ok, r1, r2, r3 = xpcall(handler, debug_traceback, req, res)
			if not ok then
				spacenet.error("http handler error: " .. tostring(r1))
				if not res._upgraded and not res._closed then
					res._sent = true
					driver.res_abort(exchange_id, 500, "internal server error")
					notify_exchange_closed(exchange_id)
				end
			elseif not res._sent and not res._upgraded and not res._closed then
				local send_ok, send_err
				if type(r1) == "number" then
					send_ok, send_err = res:send(r1, r2, r3)
				elseif type(r1) == "string" then
					send_ok, send_err = res:send(200, r1, r2)
				else
					send_ok, send_err = res:send(204, "")
				end
				if not send_ok and not res._closed then
					spacenet.error("http auto-send error: " .. tostring(send_err))
					res._sent = true
					driver.res_abort(exchange_id, 500, "internal server error")
					notify_exchange_closed(exchange_id)
				end
			elseif res._streaming and not res._closed then
				res:close()
			end
			exchanges[exchange_id] = nil
		end)
	elseif kind == "ex_closed" then
		notify_exchange_closed(a)
	end
end

spacenet.register_protocol {
	name = "http",
	id = driver.PTYPE,
	unpack = driver.unpack,
	dispatch = dispatch_http_event,
}

-- Streaming HTTP client response methods.

function StreamResponse:read(max_bytes)
	if self._closed or not self._stream_id then
		return nil
	end
	local ok, chunk, err, _, accepted = await_id_op(driver.resp_read, self._stream_id, max_bytes)
	if not ok then
		if accepted or err == "response stream closed" then
			self._closed = true
		end
		return nil, err
	end
	if chunk == nil then
		self._closed = true
		return nil
	end
	return chunk
end

function StreamResponse:close()
	if self._closed or not self._stream_id then
		return
	end
	self._closed = true
	driver.resp_close(self._stream_id)
end

StreamResponse.__close = function(self)
	self:close()
end

function StreamResponse:__gc()
	if not self._closed and self._stream_id then
		self._closed = true
		driver.resp_close(self._stream_id)
	end
end

-- WebSocket methods (shared by client and server connections).

local function wrap_ws(info)
	local ws = table_create(0, 5)
	ws._id = info.id
	ws._subprotocol = info.subprotocol or ""
	ws._closed = false
	ws._reason = nil
	ws._code = nil
	return setmetatable(ws, WebSocket)
end

function WebSocket:subprotocol()
	return self._subprotocol
end

function WebSocket:is_closed()
	return self._closed
end

function WebSocket:receive(timeout_ms)
	if self._closed then
		return nil, self._reason or "closed", self._code
	end
	local ok, res, err = await_imm_op(driver.ws_recv, self._id, timeout_ms)
	if not ok then
		return nil, err
	end
	if res.timeout then
		return nil, "timeout"
	end
	if res.closed then
		self._closed = true
		self._reason = res.reason or "closed"
		self._code = res.code
		return nil, self._reason, self._code
	end
	return res.data, res.binary == true
end

function WebSocket:send(data, binary, timeout_ms)
	if self._closed then
		return false, self._reason or "closed"
	end
	local ok, _, err = await_id_op(driver.ws_send, self._id, data, binary == true, timeout_ms)
	if not ok then
		return false, err
	end
	return true
end

function WebSocket:ping(timeout_ms)
	if self._closed then
		return false, self._reason or "closed"
	end
	local ok, _, err = await_id_op(driver.ws_ping, self._id, timeout_ms)
	if not ok then
		return false, err
	end
	return true
end

function WebSocket:close(code, reason)
	if self._closed then
		return true
	end
	local op_id = next_op_id()
	local co = coroutine_running()
	pending_ops[op_id] = co
	local ok, imm = driver.ws_close(self._id, op_id, code, reason)
	if not ok then
		pending_ops[op_id] = nil
		return false, imm
	end
	self._closed = true
	self._code = code or 1000
	self._reason = reason or "closed"
	if imm then
		pending_ops[op_id] = nil
		return true
	end
	local rok, _, rerr = wait_op(op_id, co)
	if not rok then
		return false, rerr
	end
	return true
end

function WebSocket:close_now()
	if self._closed then
		return
	end
	self._closed = true
	self._reason = self._reason or "closed"
	driver.ws_close_now(self._id)
end

WebSocket.__close = function(self)
	self:close()
end

function WebSocket:__gc()
	if not self._closed then
		self._closed = true
		driver.ws_close_now(self._id)
	end
end

-- Server Request / Response methods.

function Request:read(max_bytes)
	local op_id, co, imm_err = start_exchange_op(driver.req_read, self._exchange_id, max_bytes)
	if not op_id then
		return nil, imm_err
	end
	local ok, chunk, err = wait_op(op_id, co)
	if not ok then
		return nil, err
	end
	return chunk
end

local function merge_headers(base, extra)
	if not extra then
		return base
	end
	if type(extra) ~= "table" then
		return extra
	end
	local out = {}
	local lower_to_key = {}
	for k, v in pairs(base) do
		out[k] = v
		lower_to_key[k:lower()] = k
	end
	for k, v in pairs(extra) do
		if type(k) == "string" then
			local lk = k:lower()
			local prev = lower_to_key[lk]
			if prev and prev ~= k then
				out[prev] = nil
			end
			lower_to_key[lk] = k
		end
		out[k] = v
	end
	return out
end

function Response:header(name, value)
	assert(type(name) == "string" and name ~= "", "header name must be a non-empty string")
	local lk = name:lower()
	for k in pairs(self._headers) do
		if k:lower() == lk and k ~= name then
			self._headers[k] = nil
		end
	end
	self._headers[name] = value
	return self
end

function Response:add_header(name, value)
	assert(type(name) == "string" and name ~= "", "header name must be a non-empty string")
	local lk = name:lower()
	local existing_key
	for k in pairs(self._headers) do
		if k:lower() == lk then
			existing_key = k
			break
		end
	end
	local key = existing_key or name
	local cur = self._headers[key]
	if cur == nil then
		self._headers[key] = value
	elseif type(cur) == "table" then
		cur[#cur + 1] = value
	else
		self._headers[key] = { cur, value }
	end
	return self
end

function Response:is_closed()
	return self._closed
end

function Response:on_close(fn)
	assert(type(fn) == "function", "on_close requires a function")
	if self._closed then
		spacenet.fork(fn)
		return
	end
	self._on_close = fn
end

function Response:send(status, body, headers)
	if self._sent or self._upgraded then
		return false, "response already sent"
	end
	local merged = merge_headers(self._headers, headers)
	local op_id, co, imm_err = start_exchange_op(driver.res_send, self._exchange_id, status or 200, body or "", merged)
	if not op_id then
		return false, imm_err
	end
	self._sent = true
	local ok, _, err = wait_op(op_id, co)
	self._closed = true
	if not ok then
		return false, err
	end
	return true
end

function Response:start_stream(status, headers)
	if self._sent or self._upgraded then
		return false, "response already sent"
	end
	local merged = merge_headers(self._headers, headers)
	local op_id, co, imm_err = start_exchange_op(driver.res_stream_start, self._exchange_id, status or 200, merged)
	if not op_id then
		return false, imm_err
	end
	self._sent = true
	self._streaming = true
	local ok, _, err = wait_op(op_id, co)
	if not ok then
		self._closed = true
		return false, err
	end
	return true
end

function Response:write(chunk, flush)
	if not self._streaming then
		local ok, err = self:start_stream(200)
		if not ok then
			return false, err
		end
	end
	if self._closed then
		return false, "connection closed"
	end
	local op_id, co, imm_err = start_exchange_op(driver.res_stream_write, self._exchange_id, chunk, flush ~= false)
	if not op_id then
		return false, imm_err
	end
	local ok, _, err = wait_op(op_id, co)
	if not ok then
		self._closed = true
		return false, err
	end
	return true
end

function Response:sse_start(headers)
	local sse_hdrs = table_create(0, 3)
	sse_hdrs["Content-Type"] = "text/event-stream; charset=utf-8"
	sse_hdrs["Cache-Control"] = "no-cache"
	sse_hdrs["X-Accel-Buffering"] = "no"
	if headers then
		sse_hdrs = merge_headers(sse_hdrs, headers)
	end
	return self:start_stream(200, sse_hdrs)
end

local function sanitize_sse_field(s)
	return (tostring(s):gsub("[\r\n]", ""))
end

function Response:sse_event(event, data, id, retry_ms)
	if not self._streaming then
		local ok, err = self:sse_start()
		if not ok then
			return false, err
		end
	end
	local parts = table_create(6, 0)
	local n = 0
	if id ~= nil then
		n = n + 1
		parts[n] = "id: " .. sanitize_sse_field(id) .. "\n"
	end
	if event ~= nil and event ~= "" then
		n = n + 1
		parts[n] = "event: " .. sanitize_sse_field(event) .. "\n"
	end
	if retry_ms ~= nil then
		n = n + 1
		parts[n] = "retry: " .. sanitize_sse_field(retry_ms) .. "\n"
	end
	local payload = tostring(data or "")
	payload = payload:gsub("\r\n", "\n"):gsub("\r", "\n")
	local pos = 1
	while true do
		local nl = payload:find("\n", pos, true)
		if not nl then
			n = n + 1
			parts[n] = "data: " .. payload:sub(pos) .. "\n"
			break
		end
		n = n + 1
		parts[n] = "data: " .. payload:sub(pos, nl - 1) .. "\n"
		pos = nl + 1
	end
	n = n + 1
	parts[n] = "\n"
	return self:write(table_concat(parts), true)
end

function Response:sse_comment(text)
	if not self._streaming then
		local ok, err = self:sse_start()
		if not ok then
			return false, err
		end
	end
	return self:write(": " .. sanitize_sse_field(text or "") .. "\n\n", true)
end

function Response:upgrade(opts)
	if self._sent or self._upgraded then
		return nil, "response already sent"
	end
	local merged = merge_headers(self._headers, type(opts) == "table" and opts.headers or nil)
	local op_id, co, imm_err = start_exchange_op(driver.res_upgrade_ws, self._exchange_id, opts, merged)
	if not op_id then
		return nil, imm_err
	end
	self._sent = true
	local ok, info, err = wait_op(op_id, co)
	if not ok then
		self._closed = true
		return nil, err
	end
	self._upgraded = true
	self._closed = true
	return wrap_ws(info)
end

function Response:close()
	if self._closed or self._upgraded then
		return true
	end
	self._closed = true
	local ok, _, _, immediate = await_imm_op(driver.res_close, self._exchange_id)
	if immediate then
		notify_exchange_closed(self._exchange_id)
	end
	return ok
end

-- Server methods.

function Server:addr()
	return self._addr
end

function Server:close(timeout_ms)
	if self._closed then
		return true
	end
	local op_id = next_op_id()
	local co = coroutine_running()
	pending_ops[op_id] = co
	local ok, imm = driver.server_close(self._id, op_id, timeout_ms)
	if not ok then
		pending_ops[op_id] = nil
		return false, imm
	end
	self._closed = true
	servers[self._id] = nil
	if imm then
		pending_ops[op_id] = nil
		return true
	end
	local rok, _, rerr = wait_op(op_id, co)
	if not rok then
		return false, rerr
	end
	return true
end

Server.__close = function(self)
	self:close()
end

function Server:__gc()
	if not self._closed then
		self._closed = true
		servers[self._id] = nil
		driver.server_close_now(self._id)
	end
end

-- Public module API.

local http <const> = table_create(0, 10)

function http.request(opts)
	assert(type(opts) == "table", "http.request expects an options table")
	local ok, resp, err = await_op(driver.request, opts)
	if not ok then
		return nil, err
	end
	if resp._stream_id then
		resp._closed = false
		return setmetatable(resp, StreamResponse)
	end
	return resp
end

local function make_request_opts(method, url, body, opts)
	local req = table_create(0, 6)
	if opts then
		for k, v in pairs(opts) do
			req[k] = v
		end
	end
	req.method = method
	req.url = url
	if body ~= nil then
		req.body = body
	end
	return req
end

function http.get(url, opts)
	return http.request(make_request_opts("GET", url, nil, opts))
end

function http.head(url, opts)
	return http.request(make_request_opts("HEAD", url, nil, opts))
end

function http.delete(url, opts)
	return http.request(make_request_opts("DELETE", url, nil, opts))
end

function http.post(url, body, opts)
	return http.request(make_request_opts("POST", url, body, opts))
end

function http.put(url, body, opts)
	return http.request(make_request_opts("PUT", url, body, opts))
end

function http.patch(url, body, opts)
	return http.request(make_request_opts("PATCH", url, body, opts))
end

function http.listen(addr, handler, opts)
	assert(type(addr) == "string" and addr ~= "", "http.listen requires addr string")
	assert(type(handler) == "function", "http.listen requires a handler function")
	local id, bound_or_err = driver.listen(addr, opts)
	if not id then
		return nil, bound_or_err
	end
	servers[id] = handler
	local srv = table_create(0, 3)
	srv._id = id
	srv._addr = bound_or_err
	srv._closed = false
	return setmetatable(srv, Server)
end

http.ws = table_create(0, 1)

function http.ws.connect(url, opts)
	assert(type(url) == "string" and url ~= "", "http.ws.connect requires url string")
	local ok, info, err, resp = await_op(driver.ws_connect, url, opts)
	if not ok then
		return nil, err, resp
	end
	return wrap_ws(info)
end

http.url = {
	parse = driver.url_parse,
	parse_query = driver.url_parse_query,
	encode_query = driver.url_encode_query,
	escape = driver.url_escape,
	unescape = driver.url_unescape,
	path_escape = driver.url_path_escape,
	path_unescape = driver.url_path_unescape,
}

return http
