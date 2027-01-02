# contrib/http

Go-native HTTP/1.1, HTTP/2, HTTPS, SSE, and WebSocket contrib module for `spacenet`, backed by Go's `net/http`, `crypto/tls`, and `github.com/coder/websocket`.

All network I/O executes on Go goroutines and delivers results to Lua actors asynchronously via spacenet messages without blocking actor worker threads.

## Usage

### Lua HTTP / HTTPS / SSE / WebSocket Server & Client (`require "spacenet.http"`)

```lua
local spacenet = require "spacenet"
local http = require "spacenet.http"

spacenet.start(function()
	local srv = assert(http.listen("127.0.0.1:8080", function(req, res)
		if req.path == "/events" then
			res:sse_start()
			res:sse_event("ping", "hello", "1")
			res:close()
		elseif req.path == "/ws" then
			if req.headers["authorization"] ~= "Bearer secret" then
				res:send(401, "unauthorized")
				return
			end
			local ws, err = res:upgrade({ subprotocols = { "app.v1" } })
			if not ws then return end
			while true do
				local msg, binary = ws:receive()
				if msg == nil then break end
				ws:send("echo:" .. msg, binary)
			end
			ws:close()
		else
			res:send(200, "hello " .. req.path)
		end
	end))

	local resp = assert(http.get("http://" .. srv:addr() .. "/world"))
	assert(resp.status == 200 and resp.body == "hello /world")
	srv:close()
end)
```

> Note: When `http.ws.connect` fails with a non-101 HTTP rejection response, the third return value `resp` includes `status`, `status_text`, `proto`, `headers`, and `body`, where `body` contains the prefix exposed by `github.com/coder/websocket` (up to the first 1024 bytes).
>
> Note: A streaming `StreamResponse` or `WebSocket` permits one active reader at a time. Terminating a coroutine with `spacenet.killthread` while a read is in flight does not cancel the pending Go read; wait for the read to finish, or close the stream/socket (or bind it with `<close>` in the owning coroutine) before reconnecting.

### Integrating with Go's `net/http` Server (`NewHandler`)

```go
node, err := spacenet.New(
	spacenet.WithContrib(sphttp.New()),
	spacenet.WithFS(services),
	spacenet.WithStart("web"),
)
if err != nil {
	log.Fatal(err)
}
defer node.Close()
if err := node.Start(); err != nil {
	log.Fatal(err)
}

log.Fatal(http.ListenAndServe(":8080", sphttp.NewHandler(node, ".web")))
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
