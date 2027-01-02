package http

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/moelua"
)

type clientResponse struct {
	status     int
	statusText string
	proto      string
	headers    stdhttp.Header
	body       []byte
	streamID   uint64
}

type httpRespStream struct {
	id       uint64
	owner    uint32
	body     io.ReadCloser
	cancel   context.CancelFunc
	onClose  func()
	maxBytes int64

	mu        sync.Mutex
	closed    bool
	eof       bool
	readErr   error
	reading   bool
	bytesRead int64
}

func (st *httpRespStream) releaseIO() {
	st.mu.Lock()
	body := st.body
	cancel := st.cancel
	onClose := st.onClose
	st.body = nil
	st.cancel = nil
	st.onClose = nil
	st.mu.Unlock()

	if body != nil {
		_ = body.Close()
	}
	if cancel != nil {
		cancel()
	}
	if onClose != nil {
		onClose()
	}
}

func (st *httpRespStream) close() {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return
	}
	st.closed = true
	st.mu.Unlock()
	st.releaseIO()
}

func (m *httpManager) addRespStream(st *httpRespStream) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.respStreams[st.id] = st
	return true
}

func (m *httpManager) getRespStream(id uint64) *httpRespStream {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.respStreams[id]
}

func (m *httpManager) takeRespStream(id uint64) *httpRespStream {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.respStreams[id]
	delete(m.respStreams, id)
	return st
}

func encodeClientResponse(s *moelua.State, r *clientResponse) (moelua.Value, error) {
	if r == nil {
		return moelua.Nil(), nil
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 6)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("status", moelua.Int(int64(r.status))); err != nil {
		return moelua.Nil(), err
	}
	stVal, err := s.NewString(r.statusText)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("status_text", stVal); err != nil {
		return moelua.Nil(), err
	}
	protoVal, err := s.NewString(r.proto)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("proto", protoVal); err != nil {
		return moelua.Nil(), err
	}
	hdrVal, err := encodeHTTPHeaders(s, r.headers, false)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("headers", hdrVal); err != nil {
		return moelua.Nil(), err
	}
	if r.streamID != 0 {
		if err := tbl.SetString("_stream_id", moelua.Int(int64(r.streamID))); err != nil {
			return moelua.Nil(), err
		}
	} else {
		bodyVal, err := s.NewString(string(r.body))
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString("body", bodyVal); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

// lRequest(op_id, opts_table) starts an async HTTP request on a Go goroutine.
func (m *httpManager) lRequest(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("request requires (op_id, opts)")
	}
	opID, err := s.CheckInteger(args, 1)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	if !args[1].IsTable() {
		return nil, errors.New("request opts must be a table")
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if m.isClosed() {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http manager closed")}, nil
	}

	tbl := s.TableOf(args[1])
	rawURL, err := optStringField(s, tbl, "url")
	if err != nil || rawURL == "" {
		if err == nil {
			err = errors.New("request url is required")
		}
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	parsedURL, uerr := url.Parse(rawURL)
	if uerr != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
		msg := "invalid http/https url"
		if uerr != nil {
			msg = fmt.Sprintf("invalid url: %v", uerr)
		}
		return []moelua.Value{moelua.Bool(false), mustString(s, msg)}, nil
	}

	method, err := optStringField(s, tbl, "method")
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if method == "" {
		method = stdhttp.MethodGet
	} else {
		method = strings.ToUpper(method)
	}

	headers, err := parseHeadersTable(s, tbl.GetString("headers"))
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	var bodyCopy []byte
	if bv := tbl.GetString("body"); !bv.IsNil() {
		if !bv.IsString() {
			return []moelua.Value{moelua.Bool(false), mustString(s, "request body must be a string")}, nil
		}
		bs, _ := s.ToString(bv)
		bodyCopy = []byte(bs)
	}

	timeoutMs, hasTimeout, err := optInt64Field(tbl, "timeout_ms", int64(defaultClientTimeout/time.Millisecond))
	if err != nil || (hasTimeout && timeoutMs < 0) {
		if err == nil {
			err = errors.New("timeout_ms must be >= 0")
		}
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	maxBody, hasMaxBody, err := optInt64Field(tbl, "max_body_bytes", m.defaultMaxBodyBytes)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if !hasMaxBody {
		maxBody = m.defaultMaxBodyBytes
	}

	followRedirects, err := optBoolField(tbl, "follow_redirects", true)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	streamMode, err := optBoolField(tbl, "stream", false)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if streamMode && !hasTimeout {
		// Streaming responses (e.g. SSE) stay open until closed or actor exits unless timeout_ms is explicitly requested.
		timeoutMs = 0
	}

	tlsO, err := parseTLSOpts(s, tbl.GetString("tls"))
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	var customTLS *tlsConfigWrapper
	if tlsO != nil {
		tlsCfg, terr := buildClientTLSConfig(m.baseTLS, m.node, tlsO)
		if terr != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, terr.Error())}, nil
		}
		tr := stdhttp.DefaultTransport.(*stdhttp.Transport).Clone()
		tr.TLSClientConfig = tlsCfg
		tr.ForceAttemptHTTP2 = true
		customTLS = &tlsConfigWrapper{
			client: &stdhttp.Client{
				Transport:     tr,
				CheckRedirect: checkRedirectFunc,
			},
			tr: tr,
		}
	}

	owner := actor.Handle()
	actorCtx := actor.Context()
	reqOpID := uint64(opID)

	go func() {
		ctx, cancel := context.WithCancel(actorCtx)
		stopClose := context.AfterFunc(m.closeCtx, cancel)
		if timeoutMs > 0 {
			var tCancel context.CancelFunc
			ctx, tCancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
			origCancel := cancel
			cancel = func() {
				tCancel()
				origCancel()
			}
		}
		if !followRedirects {
			ctx = context.WithValue(ctx, noRedirectKey{}, true)
		}

		cleanup := func() {
			stopClose()
			cancel()
			if customTLS != nil {
				customTLS.tr.CloseIdleConnections()
			}
		}

		var bodyReader io.Reader
		if len(bodyCopy) > 0 {
			bodyReader = bytes.NewReader(bodyCopy)
		}
		req, rerr := stdhttp.NewRequestWithContext(ctx, method, rawURL, bodyReader)
		if rerr != nil {
			cleanup()
			m.pushOpResult(owner, reqOpID, false, nil, rerr.Error(), nil)
			return
		}
		for k, vals := range headers {
			if strings.EqualFold(k, "Host") {
				if len(vals) > 0 {
					req.Host = vals[0]
				}
				continue
			}
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}

		client := m.defaultClient
		if customTLS != nil {
			client = customTLS.client
		}
		resp, derr := client.Do(req)
		if derr != nil {
			cleanup()
			m.pushOpResult(owner, reqOpID, false, nil, derr.Error(), nil)
			return
		}

		if streamMode {
			stID := m.allocID()
			st := &httpRespStream{
				id:       stID,
				owner:    owner,
				body:     resp.Body,
				cancel:   cancel,
				maxBytes: maxBody,
				onClose: func() {
					stopClose()
					if customTLS != nil {
						customTLS.tr.CloseIdleConnections()
					}
				},
			}
			if !m.addRespStream(st) {
				st.close()
				m.pushOpResult(owner, reqOpID, false, nil, "http manager closed", nil)
				return
			}
			m.pushOpResult(owner, reqOpID, true, &clientResponse{
				status:     resp.StatusCode,
				statusText: resp.Status,
				proto:      resp.Proto,
				headers:    resp.Header.Clone(),
				streamID:   stID,
			}, "", nil)
			return
		}

		defer resp.Body.Close()
		defer cleanup()

		var data []byte
		var rberr error
		if maxBody > 0 {
			lr := io.LimitReader(resp.Body, maxBody+1)
			data, rberr = io.ReadAll(lr)
			if rberr == nil && int64(len(data)) > maxBody {
				m.pushOpResult(owner, reqOpID, false, nil, fmt.Sprintf("response body exceeds max_body_bytes (%d)", maxBody), nil)
				return
			}
		} else {
			data, rberr = io.ReadAll(resp.Body)
		}
		if rberr != nil {
			m.pushOpResult(owner, reqOpID, false, nil, rberr.Error(), nil)
			return
		}
		m.pushOpResult(owner, reqOpID, true, &clientResponse{
			status:     resp.StatusCode,
			statusText: resp.Status,
			proto:      resp.Proto,
			headers:    resp.Header.Clone(),
			body:       data,
		}, "", nil)
	}()

	return []moelua.Value{moelua.Bool(true)}, nil
}

type tlsConfigWrapper struct {
	client *stdhttp.Client
	tr     *stdhttp.Transport
}

// lRespRead(stream_id, op_id, max_bytes) reads one chunk from a streaming HTTP response body.
func (m *httpManager) lRespRead(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("resp_read requires (stream_id, op_id[, max_bytes])")
	}
	stID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	chunkSize := 32 * 1024
	if len(args) >= 3 && !args[2].IsNil() {
		n, err := s.CheckInteger(args, 3)
		if err != nil || n <= 0 {
			return nil, errors.New("max_bytes must be a positive integer")
		}
		if n > 4<<20 {
			n = 4 << 20
		}
		chunkSize = int(n)
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	st := m.getRespStream(uint64(stID))
	if st == nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, "response stream closed")}, nil
	}
	if st.owner != actor.Handle() {
		return []moelua.Value{moelua.Bool(false), mustString(s, "response stream belongs to another actor")}, nil
	}
	st.mu.Lock()
	if st.readErr != nil {
		pendingErr := st.readErr
		st.readErr = nil
		st.closed = true
		st.mu.Unlock()
		m.takeRespStream(st.id)
		st.releaseIO()
		m.pushOpResult(actor.Handle(), uint64(opID), false, nil, pendingErr.Error(), nil)
		return []moelua.Value{moelua.Bool(true)}, nil
	}
	if st.eof {
		st.closed = true
		st.mu.Unlock()
		m.takeRespStream(st.id)
		m.pushOpResult(actor.Handle(), uint64(opID), true, nil, "", nil)
		return []moelua.Value{moelua.Bool(true)}, nil
	}
	if st.closed || st.body == nil {
		st.mu.Unlock()
		return []moelua.Value{moelua.Bool(false), mustString(s, "response stream closed")}, nil
	}
	if st.reading {
		st.mu.Unlock()
		return []moelua.Value{moelua.Bool(false), mustString(s, "concurrent read on response stream")}, nil
	}
	st.reading = true
	body := st.body
	st.mu.Unlock()

	owner := actor.Handle()
	reqOpID := uint64(opID)
	go func() {
		buf := make([]byte, chunkSize)
		n, rerr := readChunk(body, buf)

		st.mu.Lock()
		st.reading = false
		st.bytesRead += int64(n)
		overLimit := st.maxBytes > 0 && st.bytesRead > st.maxBytes
		if n > 0 && rerr != nil && !overLimit {
			if errors.Is(rerr, io.EOF) {
				st.eof = true
			} else {
				st.readErr = rerr
			}
		}
		st.mu.Unlock()

		if overLimit {
			if taken := m.takeRespStream(st.id); taken != nil {
				taken.close()
			} else {
				st.close()
			}
			m.pushOpResult(owner, reqOpID, false, nil, fmt.Sprintf("response body exceeds max_body_bytes (%d)", st.maxBytes), nil)
			return
		}
		if n > 0 {
			if rerr != nil {
				st.releaseIO()
			}
			m.pushOpResult(owner, reqOpID, true, buf[:n], "", nil)
			return
		}
		if errors.Is(rerr, io.EOF) {
			if taken := m.takeRespStream(st.id); taken != nil {
				taken.close()
			} else {
				st.close()
			}
			m.pushOpResult(owner, reqOpID, true, nil, "", nil)
			return
		}
		if taken := m.takeRespStream(st.id); taken != nil {
			taken.close()
		} else {
			st.close()
		}
		m.pushOpResult(owner, reqOpID, false, nil, rerr.Error(), nil)
	}()

	return []moelua.Value{moelua.Bool(true)}, nil
}

// lRespClose(stream_id) closes a streaming HTTP response body immediately (safe from __gc).
func (m *httpManager) lRespClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, nil
	}
	stID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if st := m.getRespStream(uint64(stID)); st != nil && st.owner == actor.Handle() {
		if taken := m.takeRespStream(uint64(stID)); taken != nil {
			taken.close()
		}
	}
	return nil, nil
}

func mustString(s *moelua.State, str string) moelua.Value {
	v, err := s.NewString(str)
	if err != nil {
		return moelua.Nil()
	}
	return v
}

// readChunk performs one non-empty read from r, retrying (0, nil) no-progress
// reads up to Go's standard 100-attempt threshold before returning io.ErrNoProgress.
func readChunk(r io.Reader, buf []byte) (int, error) {
	const maxEmptyReads = 100
	for range maxEmptyReads {
		n, err := r.Read(buf)
		if n > 0 || err != nil {
			return n, err
		}
	}
	return 0, io.ErrNoProgress
}

// checkBytes copies Lua string argument idx (1-based) directly into a Go []byte
// without an intermediate Go string allocation when the value is already a Lua string.
func checkBytes(s *moelua.State, args []moelua.Value, idx int) ([]byte, error) {
	if idx >= 1 && idx <= len(args) {
		if sv, ok := s.StringView(args[idx-1]); ok {
			return []byte(sv), nil
		}
	}
	str, err := s.CheckString(args, idx)
	if err != nil {
		return nil, err
	}
	return []byte(str), nil
}

// Go net/url helpers exposed to Lua.

func lURLParse(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	u, perr := url.Parse(raw)
	if perr != nil {
		return []moelua.Value{moelua.Nil(), mustString(s, perr.Error())}, nil
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 10)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	setStr := func(k, v string) error {
		sv, serr := s.NewString(v)
		if serr != nil {
			return serr
		}
		return tbl.SetString(k, sv)
	}
	if err := setStr("scheme", u.Scheme); err != nil {
		return nil, err
	}
	if err := setStr("host", u.Host); err != nil {
		return nil, err
	}
	if err := setStr("hostname", u.Hostname()); err != nil {
		return nil, err
	}
	if err := setStr("port", u.Port()); err != nil {
		return nil, err
	}
	if err := setStr("path", u.Path); err != nil {
		return nil, err
	}
	if err := setStr("raw_path", u.EscapedPath()); err != nil {
		return nil, err
	}
	if err := setStr("query", u.RawQuery); err != nil {
		return nil, err
	}
	if err := setStr("fragment", u.Fragment); err != nil {
		return nil, err
	}
	if u.User != nil {
		if err := setStr("user", u.User.String()); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

func encodeQueryValues(s *moelua.State, vals url.Values) (moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, len(vals))
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	for k, list := range vals {
		if len(list) == 1 {
			sv, serr := s.NewString(list[0])
			if serr != nil {
				return moelua.Nil(), serr
			}
			if err := tbl.SetString(k, sv); err != nil {
				return moelua.Nil(), err
			}
			continue
		}
		arr, aerr := s.NewTable(len(list), 0)
		if aerr != nil {
			return moelua.Nil(), aerr
		}
		if err := s.PinTemp(arr.Value()); err != nil {
			return moelua.Nil(), err
		}
		for i, v := range list {
			sv, serr := s.NewString(v)
			if serr != nil {
				return moelua.Nil(), serr
			}
			if err := arr.SetInt(int64(i+1), sv); err != nil {
				return moelua.Nil(), err
			}
		}
		if err := tbl.SetString(k, arr.Value()); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

func lURLParseQuery(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	vals, perr := url.ParseQuery(raw)
	if perr != nil {
		return []moelua.Value{moelua.Nil(), mustString(s, perr.Error())}, nil
	}
	tbl, err := encodeQueryValues(s, vals)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{tbl}, nil
}

func lURLEncodeQuery(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 || !args[0].IsTable() {
		return nil, errors.New("encode_query requires a table")
	}
	tbl := s.TableOf(args[0])
	vals := make(url.Values)
	key := moelua.Nil()
	for {
		nk, nv, ok, err := tbl.Next(key)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		key = nk
		if !nk.IsString() {
			return nil, errors.New("query key must be a string")
		}
		k, _ := s.ToString(nk)
		switch {
		case nv.IsString() || nv.IsNumber() || nv.IsBool():
			vals.Add(k, s.FormatValue(nv))
		case nv.IsTable():
			arr := s.TableOf(nv)
			n := arr.Len()
			for i := int64(1); i <= int64(n); i++ {
				elem := arr.GetInt(i)
				vals.Add(k, s.FormatValue(elem))
			}
		default:
			return nil, fmt.Errorf("unsupported query value type for key %q", k)
		}
	}
	out, err := s.NewString(vals.Encode())
	if err != nil {
		return nil, err
	}
	return []moelua.Value{out}, nil
}

func lURLEscape(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	out, err := s.NewString(url.QueryEscape(raw))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{out}, nil
}

func lURLUnescape(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	dec, uerr := url.QueryUnescape(raw)
	if uerr != nil {
		return []moelua.Value{moelua.Nil(), mustString(s, uerr.Error())}, nil
	}
	out, err := s.NewString(dec)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{out}, nil
}

func lURLPathEscape(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	out, err := s.NewString(url.PathEscape(raw))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{out}, nil
}

func lURLPathUnescape(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	dec, uerr := url.PathUnescape(raw)
	if uerr != nil {
		return []moelua.Value{moelua.Nil(), mustString(s, uerr.Error())}, nil
	}
	out, err := s.NewString(dec)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{out}, nil
}
