package socket

import (
	"bytes"
	"strings"
	"testing"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

// TestSocketBufferNodePoolAndOOMSafety verifies linked bufferNode queue and
// free-node pool invariants in buffer.go:
// - delimiter split across 2 and 3 chunks, exact chunk boundary, zero-length/empty readline
// - check-only readline (arg 2 nil) without consuming, readall on single and multi-chunk
// - 1024 vs 1025 byte boundary payloads with embedded NUL bytes
// - OOM during pop/readline/readall preserves buffered bytes untouched until memory is restored
// - exhausted nodes are returned to the free pool in FIFO order and reused on subsequent pushes
// - independent pools keep distinct free-head tokens and non-MsgBuf tokens are rejected by lDrop
func TestSocketBufferNodePoolAndOOMSafety(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	node, err := runtime.NewNode(runtime.Config{Threads: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	m := &manager{node: node}

	pool, err := s.NewTable(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	poolPin, err := s.Pin(pool.Value())
	if err != nil {
		t.Fatal(err)
	}
	defer poolPin.Release()

	bufRes, err := m.lNewBuffer(s, nil)
	if err != nil || len(bufRes) != 1 {
		t.Fatalf("lNewBuffer failed: %v", err)
	}
	bufVal := bufRes[0]
	bufPin, err := s.Pin(bufVal)
	if err != nil {
		t.Fatal(err)
	}
	defer bufPin.Release()

	sb, err := checkSocketBuffer(s, []moelua.Value{bufVal})
	if err != nil {
		t.Fatal(err)
	}

	pushChunk := func(data []byte) int64 {
		t.Helper()
		tok := node.Msgs().AllocCopy(data)
		res, err := m.lPushBuffer(s, []moelua.Value{bufVal, pool.Value(), runtime.LightUDToken(tok), moelua.Int(int64(len(data)))})
		if err != nil || len(res) != 1 {
			t.Fatalf("lPushBuffer failed: %v", err)
		}
		return res[0].Int()
	}

	// 1. Empty buffer edge cases: readline("") returns no result/nil (matching lua-socket.c:292), check returns nil.
	emptySep, err := s.NewString("")
	if err != nil {
		t.Fatal(err)
	}
	emptySepPin, err := s.Pin(emptySep)
	if err != nil {
		t.Fatal(err)
	}
	defer emptySepPin.Release()
	res, err := m.lReadLine(s, []moelua.Value{bufVal, pool.Value(), emptySep})
	if err != nil || len(res) != 0 {
		t.Fatalf("empty buffer readline('') = (%v, %v), want empty/nil", res, err)
	}
	crlf, err := s.NewString("\r\n")
	if err != nil {
		t.Fatal(err)
	}
	crlfPin, err := s.Pin(crlf)
	if err != nil {
		t.Fatal(err)
	}
	defer crlfPin.Release()

	res, err = m.lReadLine(s, []moelua.Value{bufVal, moelua.Nil(), crlf})
	if err != nil || len(res) != 0 {
		t.Fatalf("empty buffer check readline = (%v, %v), want empty/nil", res, err)
	}

	// 2. Delimiter split across 3 chunks: "hel" + "lo\r" + "\nworld\r\n"
	pushChunk([]byte("hel"))
	pushChunk([]byte("lo\r"))
	pushChunk([]byte("\nworld\r\n"))

	// Check-only (arg 2 nil) must report true without consuming any bytes.
	res, err = m.lReadLine(s, []moelua.Value{bufVal, moelua.Nil(), crlf})
	if err != nil || len(res) != 1 || !res[0].IsTrue() {
		t.Fatalf("check readline expected true, got (%v, %v)", res, err)
	}
	if sb.size != len("hello\r\nworld\r\n") {
		t.Fatalf("check readline mutated buffer size to %d", sb.size)
	}

	// First readline consumes 3 chunks' boundary and returns exhausted nodes to pool[1].
	res, err = m.lReadLine(s, []moelua.Value{bufVal, pool.Value(), crlf})
	if err != nil || len(res) != 1 {
		t.Fatalf("readline 1 failed: %v", err)
	}
	if got, _ := s.ToString(res[0]); got != "hello" {
		t.Fatalf("readline 1 = %q, want %q", got, "hello")
	}
	if pool.Len() != 2 || !pool.GetInt(1).IsLightUD() || !pool.GetInt(2).IsUserdata() {
		t.Fatalf("expected shared pool layout (#pool=2, pool[1]=lightud, pool[2]=userdata), got len=%d p1=%v p2=%v", pool.Len(), pool.GetInt(1).TypeName(), pool.GetInt(2).TypeName())
	}

	// Second readline hits exact chunk end.
	res, err = m.lReadLine(s, []moelua.Value{bufVal, pool.Value(), crlf})
	if err != nil || len(res) != 1 {
		t.Fatalf("readline 2 failed: %v", err)
	}
	if got, _ := s.ToString(res[0]); got != "world" {
		t.Fatalf("readline 2 = %q, want %q", got, "world")
	}
	if sb.size != 0 || sb.head != nil {
		t.Fatalf("expected empty buffer after exact-end readline, size=%d", sb.size)
	}

	// 3. 1024-byte vs 1025-byte payloads (with embedded NUL) across multi-chunk pop + OOM preservation.
	for _, n := range []int{1024, 1025} {
		payload := bytes.Repeat([]byte("A"), n)
		payload[n/2] = 0
		pushChunk(payload[:512])
		pushChunk(payload[512:])

		s.SetMemoryLimit(1)
		if _, err := m.lPopBuffer(s, []moelua.Value{bufVal, pool.Value(), moelua.Int(int64(n))}); err == nil {
			t.Fatalf("expected OOM on lPopBuffer(%d) under 1-byte limit", n)
		}
		if sb.size != n {
			t.Fatalf("OOM on lPopBuffer(%d) corrupted buffer size: got %d, want %d", n, sb.size, n)
		}

		s.SetMemoryLimit(0)
		res, err = m.lPopBuffer(s, []moelua.Value{bufVal, pool.Value(), moelua.Int(int64(n))})
		if err != nil || len(res) != 2 {
			t.Fatalf("retry lPopBuffer(%d) failed: %v", n, err)
		}
		if got, _ := s.ToString(res[0]); !bytes.Equal([]byte(got), payload) {
			t.Fatalf("lPopBuffer(%d) payload mismatch (got len %d)", n, len(got))
		}
		if sb.size != 0 || res[1].Int() != 0 {
			t.Fatalf("expected size 0 after lPopBuffer(%d), got sb.size=%d ret=%d", n, sb.size, res[1].Int())
		}
	}

	// 4. readall on single-chunk + OOM preservation.
	pushChunk([]byte("single\x00chunk"))
	s.SetMemoryLimit(1)
	if _, err := m.lReadAll(s, []moelua.Value{bufVal, pool.Value()}); err == nil {
		t.Fatal("expected OOM on lReadAll under 1-byte limit")
	}
	if sb.size != len("single\x00chunk") {
		t.Fatalf("OOM on lReadAll mutated buffer size to %d", sb.size)
	}
	s.SetMemoryLimit(0)
	res, err = m.lReadAll(s, []moelua.Value{bufVal, pool.Value()})
	if err != nil || len(res) != 1 {
		t.Fatalf("lReadAll failed: %v", err)
	}
	if got, _ := s.ToString(res[0]); got != "single\x00chunk" {
		t.Fatalf("lReadAll = %q, want %q", got, "single\x00chunk")
	}

	// 5. lPushBuffer and lDrop reject debug.upvalueid and non-KindMsgBuf tokens.
	uvRes, err := s.DoString(`local x = 1; local function f() return x end; return debug.upvalueid(f, 1)`)
	if err != nil || len(uvRes) != 1 {
		t.Fatalf("failed to get upvalueid: %v", err)
	}
	if _, err := m.lPushBuffer(s, []moelua.Value{bufVal, pool.Value(), uvRes[0], moelua.Int(4)}); err == nil || !strings.Contains(err.Error(), "message block") {
		t.Fatalf("lPushBuffer should reject debug.upvalueid, got %v", err)
	}
	if _, err := m.lDrop(s, []moelua.Value{uvRes[0], moelua.Int(4)}); err == nil {
		t.Fatal("lDrop should reject debug.upvalueid")
	}
	for _, kind := range []runtime.TokenKind{runtime.KindShareMatrix, runtime.KindMulticastBuf} {
		tok := node.Objs().Put(kind, struct{}{})
		if _, err := m.lDrop(s, []moelua.Value{runtime.LightUDToken(tok), moelua.Int(1)}); err == nil {
			node.Objs().Delete(kind, tok)
			t.Fatalf("lDrop must reject non-KindMsgBuf token kind=%v", kind)
		}
		node.Objs().Delete(kind, tok)
	}

	// 6. Shared pool table across two buffers, 17-node chunk growth (#pool: 2 -> 3),
	//    and zero-length push + readline("") returning "" and freeing node.
	pool2, err := s.NewTable(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	pool2Pin, err := s.Pin(pool2.Value())
	if err != nil {
		t.Fatal(err)
	}
	defer pool2Pin.Release()

	bufARes, err := m.lNewBuffer(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	bufBRes, err := m.lNewBuffer(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	bufABPins, err := s.PinAll(bufARes[0], bufBRes[0])
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, p := range bufABPins {
			p.Release()
		}
	}()

	pushTo := func(b moelua.Value, data []byte) {
		t.Helper()
		tok := node.Msgs().AllocCopy(data)
		if _, err := m.lPushBuffer(s, []moelua.Value{b, pool2.Value(), runtime.LightUDToken(tok), moelua.Int(int64(len(data)))}); err != nil {
			t.Fatalf("pushTo(%d) failed: %v", len(data), err)
		}
	}

	pushTo(bufARes[0], []byte("abc"))
	if pool2.Len() != 2 || !pool2.GetInt(1).IsLightUD() || !pool2.GetInt(2).IsUserdata() {
		t.Fatalf("pool layout mismatch: len=%d p1=%s p2=%s", pool2.Len(), pool2.GetInt(1).TypeName(), pool2.GetInt(2).TypeName())
	}
	res, err = m.lPopBuffer(s, []moelua.Value{bufARes[0], pool2.Value(), moelua.Int(3)})
	if err != nil || len(res) != 2 {
		t.Fatalf("pop bufA failed: %v", err)
	}
	lastHead := pool2.GetInt(1)
	pushTo(bufBRes[0], []byte("second"))
	if pool2.Len() != 2 || s.RawEqual(lastHead, pool2.GetInt(1)) {
		t.Fatalf("expected pool2 reuse by bufB to advance pool[1], len=%d", pool2.Len())
	}
	res, err = m.lPopBuffer(s, []moelua.Value{bufBRes[0], pool2.Value(), moelua.Int(6)})
	if err != nil || len(res) != 2 {
		t.Fatalf("pop bufB failed: %v", err)
	}
	if !s.RawEqual(lastHead, pool2.GetInt(1)) {
		t.Fatal("expected pop bufB to return node back to pool[1] head")
	}

	for i := 0; i < 17; i++ {
		pushTo(bufARes[0], []byte("a"))
	}
	if pool2.Len() != 3 {
		t.Fatalf("expected 17 pushes to grow pool to 3 slots, got %d", pool2.Len())
	}
	allRes, err := m.lReadAll(s, []moelua.Value{bufARes[0], pool2.Value()})
	if err != nil || len(allRes) != 1 {
		t.Fatalf("readall 17 failed: %v", err)
	}
	if got, _ := s.ToString(allRes[0]); len(got) != 17 {
		t.Fatalf("readall 17 len = %d, want 17", len(got))
	}

	pushTo(bufARes[0], nil)
	zRes, err := m.lReadLine(s, []moelua.Value{bufARes[0], pool2.Value(), emptySep})
	if err != nil || len(zRes) != 1 {
		t.Fatalf("readline('') after zero-length push = (%v, %v), want empty string", zRes, err)
	}
	if got, ok := s.ToString(zRes[0]); !ok || got != "" {
		t.Fatalf("readline('') got (%q, %v), want (\"\", true)", got, ok)
	}
	zRes2, err := m.lReadLine(s, []moelua.Value{bufARes[0], pool2.Value(), emptySep})
	if err != nil || len(zRes2) != 0 {
		t.Fatalf("second readline('') after zero-length drain = (%v, %v), want nil", zRes2, err)
	}

	pushTo(bufARes[0], nil)
	pushTo(bufARes[0], []byte("hi\r\n"))
	lineRes, err := m.lReadLine(s, []moelua.Value{bufARes[0], pool2.Value(), crlf})
	if err != nil || len(lineRes) != 1 {
		t.Fatalf("readline after leading zero-length node failed: (%v, %v)", lineRes, err)
	}
	if got, _ := s.ToString(lineRes[0]); got != "hi" {
		t.Fatalf("readline after leading zero-length node = %q, want \"hi\"", got)
	}

	// 7. Independent pool tables must have distinct free-head tokens (pool[1]).
	indP1, err := s.NewTable(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	indP2, err := s.NewTable(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	indB1, err := m.lNewBuffer(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	indB2, err := m.lNewBuffer(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	indPins, err := s.PinAll(indP1.Value(), indP2.Value(), indB1[0], indB2[0])
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, p := range indPins {
			p.Release()
		}
	}()
	t1 := node.Msgs().AllocCopy([]byte("first"))
	t2 := node.Msgs().AllocCopy([]byte("second"))
	if _, err := m.lPushBuffer(s, []moelua.Value{indB1[0], indP1.Value(), runtime.LightUDToken(t1), moelua.Int(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.lPushBuffer(s, []moelua.Value{indB2[0], indP2.Value(), runtime.LightUDToken(t2), moelua.Int(6)}); err != nil {
		t.Fatal(err)
	}
	if s.RawEqual(indP1.GetInt(1), indP2.GetInt(1)) {
		t.Fatal("independent pool tables must have distinct free-head tokens")
	}
	if r1, err := m.lReadAll(s, []moelua.Value{indB1[0], indP1.Value()}); err != nil || len(r1) != 1 {
		t.Fatalf("readall indB1 failed: %v", err)
	} else if gs, _ := s.ToString(r1[0]); gs != "first" {
		t.Fatalf("indB1 = %q, want \"first\"", gs)
	}
	if r2, err := m.lReadAll(s, []moelua.Value{indB2[0], indP2.Value()}); err != nil || len(r2) != 1 {
		t.Fatalf("readall indB2 failed: %v", err)
	} else if gs, _ := s.ToString(r2[0]); gs != "second" {
		t.Fatalf("indB2 = %q, want \"second\"", gs)
	}
}

// TestExtractSendPayloadAllocBudgetAndBytes verifies that two-pass send-table
// concatenation allocates only the single output slice and copies exact bytes.
func TestExtractSendPayloadAllocBudgetAndBytes(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	node, err := runtime.NewNode(runtime.Config{Threads: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	sendTbl, err := s.NewTable(4, 0)
	if err != nil {
		t.Fatal(err)
	}
	sendPin, err := s.Pin(sendTbl.Value())
	if err != nil {
		t.Fatal(err)
	}
	defer sendPin.Release()

	chunk4K := bytes.Repeat([]byte("A\x00"), 2048)
	var want bytes.Buffer
	for i := int64(1); i <= 4; i++ {
		want.Write(chunk4K)
		sv, serr := s.NewString(string(chunk4K))
		if serr != nil {
			t.Fatal(serr)
		}
		if err := sendTbl.SetInt(i, sv); err != nil {
			t.Fatal(err)
		}
	}
	sendArgs := []moelua.Value{sendTbl.Value()}

	// Verify exact byte content outside the allocation measurement loop.
	got, err := extractSendPayload(node, nil, s, sendArgs, 0)
	if err != nil {
		t.Fatalf("extractSendPayload failed: %v", err)
	}
	if !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("extractSendPayload wrong payload bytes (len=%d, want=%d)", len(got), want.Len())
	}

	allocs := testing.AllocsPerRun(50, func() {
		out, serr := extractSendPayload(node, nil, s, sendArgs, 0)
		if serr != nil || len(out) != want.Len() {
			t.Fatalf("extractSendPayload failed: len=%d err=%v", len(out), serr)
		}
	})
	if allocs > 1 {
		t.Fatalf("extractSendPayload allocated %.1f allocs/run for 4x4K strings, want <= 1", allocs)
	}
}
