package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	stdruntime "runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
)

func TestHandleRegistryWraparound(t *testing.T) {
	reg := NewHandleRegistry(0)

	// Force handleIndex right near 24-bit wraparound boundary (0xfffffd).
	reg.handleIndex = 0xfffffd

	var handles []uint32
	for i := 0; i < 6; i++ {
		a := &Actor{}
		a.ref.Store(1)
		h := reg.Register(a)
		if h == 0 {
			t.Fatalf("handle %d unexpectedly 0", i)
		}
		handles = append(handles, h)
	}
	// Expect 0xfffffd, 0xfffffe, 0xffffff, 1, 2, 3 (never 0).
	want := []uint32{0xfffffd, 0xfffffe, 0xffffff, 1, 2, 3}
	for i, w := range want {
		if handles[i] != w {
			t.Fatalf("wraparound handle[%d] = 0x%x, want 0x%x", i, handles[i], w)
		}
	}

	// Verify Grab/Retire and slot table reuse under churn.
	for _, h := range handles {
		a := reg.Grab(h)
		if a == nil || a.handle != h {
			t.Fatalf("Grab(0x%x) failed", h)
		}
		if retired := reg.Retire(h); retired == nil {
			t.Fatalf("Retire(0x%x) returned nil", h)
		}
		if reg.Grab(h) != nil {
			t.Fatalf("Grab(0x%x) after Retire should be nil", h)
		}
	}

	// Churn 5000 sequential register/retire cycles; slot table should stay tiny.
	for i := 0; i < 5000; i++ {
		a := &Actor{}
		a.ref.Store(1)
		h := reg.Register(a)
		reg.Retire(h)
	}
	if len(reg.slots.entries) > 32 {
		t.Fatalf("handle slot table grew unexpectedly under churn: %d", len(reg.slots.entries))
	}
}

func TestMsgRegistryGenerationSafety(t *testing.T) {
	r := NewMsgRegistry()
	tok1 := r.AllocCopy([]byte("hello"))
	if buf, ok := r.Borrow(tok1); !ok || string(buf) != "hello" {
		t.Fatalf("Borrow failed: %q %v", string(buf), ok)
	}
	if buf, ok := r.Take(tok1); !ok || string(buf) != "hello" {
		t.Fatalf("Take failed: %q %v", string(buf), ok)
	}
	// Double free / stale token must be rejected.
	if _, ok := r.Borrow(tok1); ok {
		t.Fatal("stale token Borrow succeeded")
	}
	if r.Free(tok1) {
		t.Fatal("stale token Free succeeded")
	}
	// Reallocated slot must get a fresh generation.
	tok2 := r.AllocCopy([]byte("world"))
	if tok2 == tok1 {
		t.Fatalf("reallocated token collided with stale token: 0x%x", tok2)
	}
	if buf, ok := r.Take(tok2); !ok || string(buf) != "world" {
		t.Fatalf("Take(tok2) failed: %q %v", string(buf), ok)
	}
}

func TestSeriRoundTripAndPairs(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`
		local proxy = setmetatable({}, {
			__pairs = function()
				local data = { a = 1, b = "two", c = true }
				return next, data, nil
			end
		})
		return nil, true, false, 0, 42, -99999, 1000000000000, 3.14159, "short", string.rep("x", 100), { 10, 20, 30, k = "v" }, proxy
	`)
	if err != nil {
		t.Fatal(err)
	}
	packed, err := PackLuaValues(s, res)
	if err != nil {
		t.Fatal(err)
	}
	unpacked, err := UnpackLuaValues(s, packed)
	if err != nil {
		t.Fatal(err)
	}
	if len(unpacked) != len(res) {
		t.Fatalf("unpacked len = %d, want %d", len(unpacked), len(res))
	}
	if !unpacked[0].IsNil() || !unpacked[1].IsTrue() || !unpacked[2].IsFalse() {
		t.Fatalf("nil/bool mismatch")
	}
	if unpacked[3].Int() != 0 || unpacked[4].Int() != 42 || unpacked[5].Int() != -99999 || unpacked[6].Int() != 1000000000000 {
		t.Fatalf("int mismatch")
	}
	if unpacked[7].Float() != 3.14159 {
		t.Fatalf("float mismatch: %v", unpacked[7].Float())
	}
	if str, _ := s.ToString(unpacked[8]); str != "short" {
		t.Fatalf("short string mismatch: %q", str)
	}
	if str, _ := s.ToString(unpacked[9]); len(str) != 100 {
		t.Fatalf("long string mismatch: len=%d", len(str))
	}
	tbl := s.TableOf(unpacked[10])
	if tbl.GetInt(1).Int() != 10 || tbl.GetInt(3).Int() != 30 {
		t.Fatalf("table array mismatch")
	}
	if v, _ := s.ToString(tbl.GetString("k")); v != "v" {
		t.Fatalf("table hash mismatch")
	}
	proxyTbl := s.TableOf(unpacked[11])
	if proxyTbl.GetString("a").Int() != 1 || !proxyTbl.GetString("c").IsTrue() {
		t.Fatalf("__pairs table mismatch")
	}
}

type closeRecorder struct{ closed *atomic.Bool }

func (c closeRecorder) Close() error { c.closed.Store(true); return nil }

func TestInitContribFailureDoesNotDeadlock(t *testing.T) {
	var firstClosed atomic.Bool
	done := make(chan error, 1)
	go func() {
		_, err := NewNode(Config{
			LogOutput: io.Discard,
			InitHooks: []InitHook{
				{
					Name: "first",
					Fn: func(_ *Node) (io.Closer, error) {
						return closeRecorder{closed: &firstClosed}, nil
					},
				},
				{
					Name: "failing",
					Fn: func(_ *Node) (io.Closer, error) {
						return nil, errors.New("boom")
					},
				},
			},
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected init error, got nil")
		}
		if !firstClosed.Load() {
			t.Fatal("expected first contrib closer to be called on partial init failure")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("NewNode deadlocked when contrib InitNode failed")
	}
}

func TestUnpackGoValuesRejectsNonComparableKey(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`return { [{1, 2}] = "val" }`)
	if err != nil {
		t.Fatal(err)
	}
	packed, err := PackLuaValues(s, res)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UnpackGoValues(packed); err == nil {
		t.Fatal("expected error for non-comparable table key in UnpackGoValues")
	}
}

type dummyService struct {
	releaseCh chan struct{}
}

func (d *dummyService) Init(_ *Actor, _ string) error { return nil }
func (d *dummyService) Dispatch(a *Actor, _ *Message) error {
	if d.releaseCh != nil {
		<-d.releaseCh
		a.Node().Kill(a, 0)
	}
	return nil
}
func (d *dummyService) Signal(_ *Actor, _ int) {}
func (d *dummyService) Close(_ *Actor)         {}

func TestWaitResetsAcrossSequentialLaunches(t *testing.T) {
	n, err := NewNode(Config{Threads: 2, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	n.svcMu.Lock()
	n.services["s1"] = func() ServiceHandler { return &dummyService{releaseCh: ch1} }
	n.services["s2"] = func() ServiceHandler { return &dummyService{releaseCh: ch2} }
	n.svcMu.Unlock()

	h1, err := n.Launch("s1", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = n.Send(nil, 0, h1, PTypeText, 0, []byte("go"))
	close(ch1)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel1()
	if err := n.Wait(ctx1); err != nil {
		t.Fatalf("first Wait failed: %v", err)
	}

	// Launch a second service after activeActors reached 0; Wait must block until it exits.
	h2, err := n.Launch("s2", "")
	if err != nil {
		t.Fatal(err)
	}
	waitDone := make(chan error, 1)
	go func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel2()
		waitDone <- n.Wait(ctx2)
	}()

	select {
	case err := <-waitDone:
		t.Fatalf("second Wait returned prematurely while s2 was still active: %v", err)
	case <-time.After(80 * time.Millisecond):
	}

	_ = n.Send(nil, 0, h2, PTypeText, 0, []byte("go"))
	close(ch2)
	if err := <-waitDone; err != nil {
		t.Fatalf("second Wait failed: %v", err)
	}
}

func TestHarborDeliveryFailureToRetiredGlobalService(t *testing.T) {
	n, err := NewNode(Config{Threads: 2, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	n.svcMu.Lock()
	n.services["noop"] = func() ServiceHandler { return &dummyService{} }
	n.svcMu.Unlock()
	harborH, err := n.Launch("harbor", "")
	if err != nil {
		t.Fatal(err)
	}
	svcH, err := n.Launch("noop", "")
	if err != nil {
		t.Fatal(err)
	}
	// Register global name "GSVC" pointing to svcH.
	_ = n.Send(nil, svcH, harborH, PTypeHarbor, 0, []byte("N GSVC"))
	time.Sleep(50 * time.Millisecond)

	// Retire svcH; SendName to "GSVC" must return -1 instead of succeeding silently.
	n.Kill(nil, svcH)
	if ret := n.SendName(nil, 0, "GSVC", PTypeLua, 1, []byte("ping")); ret != -1 {
		t.Fatalf("SendName to retired global service returned %d, want -1", ret)
	}
}

func TestCallLuaUnblocksOnNodeClose(t *testing.T) {
	n, err := NewNode(Config{Threads: 2, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	// Service that consumes the message without replying.
	gotMsg := make(chan struct{}, 1)
	n.svcMu.Lock()
	n.services["silent"] = func() ServiceHandler {
		return &callbackService{onDispatch: func(_ *Actor, _ *Message) {
			select {
			case gotMsg <- struct{}{}:
			default:
			}
		}}
	}
	n.svcMu.Unlock()

	h, err := n.Launch("silent", "")
	if err != nil {
		t.Fatal(err)
	}
	n.handles.NameHandle(h, "silent")

	errCh := make(chan error, 1)
	go func() {
		_, cerr := n.CallLua(context.Background(), ".silent", "hello")
		errCh <- cerr
	}()

	select {
	case <-gotMsg:
	case <-time.After(2 * time.Second):
		t.Fatal("silent service did not receive message")
	}

	_ = n.Close()
	select {
	case cerr := <-errCh:
		if cerr == nil {
			t.Fatal("expected CallLua error on node close, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CallLua blocked after Node.Close()")
	}
}

type callbackService struct {
	onDispatch func(*Actor, *Message)
}

func (c *callbackService) Init(_ *Actor, _ string) error { return nil }
func (c *callbackService) Dispatch(a *Actor, m *Message) error {
	if c.onDispatch != nil {
		c.onDispatch(a, m)
	}
	return nil
}
func (c *callbackService) Signal(_ *Actor, _ int) {}
func (c *callbackService) Close(_ *Actor)         {}

func TestNodeExtGeneric(t *testing.T) {
	n, err := NewNode(Config{Threads: 1, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	type state struct{ id int }
	if got, ok := n.Ext[*state]("missing"); ok || got != nil {
		t.Fatalf("missing key: got (%v, %v), want (nil, false)", got, ok)
	}

	want := &state{id: 42}
	n.SetExt("k", want)
	if got, ok := n.Ext[*state]("k"); !ok || got != want {
		t.Fatalf("matching type: got (%v, %v), want (%v, true)", got, ok, want)
	}
	if got, ok := n.Ext[string]("k"); ok || got != "" {
		t.Fatalf("mismatched type: got (%q, %v), want (\"\", false)", got, ok)
	}
	if got, ok := n.Ext[any]("k"); !ok || got != want {
		t.Fatalf("any type: got (%v, %v), want (%v, true)", got, ok, want)
	}

	n.SetExt("nilval", nil)
	if got, ok := n.Ext[*state]("nilval"); ok || got != nil {
		t.Fatalf("nil value: got (%v, %v), want (nil, false)", got, ok)
	}
}

func TestObjRegistryGeneric(t *testing.T) {
	reg := NewObjRegistry()
	type item struct{ id int }
	want := &item{id: 7}
	tok := reg.Put(KindSprotoObj, want)

	if got, ok := reg.Get[*item](KindSprotoObj, tok); !ok || got != want {
		t.Fatalf("Get matching type: got (%v, %v), want (%v, true)", got, ok, want)
	}
	if got, ok := reg.Get[string](KindSprotoObj, tok); ok || got != "" {
		t.Fatalf("Get mismatched type: got (%q, %v), want (\"\", false)", got, ok)
	}
	if got, ok := reg.Take[string](KindSprotoObj, tok); ok || got != "" {
		t.Fatalf("Take mismatched type must not remove entry: got (%q, %v)", got, ok)
	}
	if got, ok := reg.Take[*item](KindSprotoObj, tok); !ok || got != want {
		t.Fatalf("Take matching type: got (%v, %v), want (%v, true)", got, ok, want)
	}
	if _, ok := reg.Get[*item](KindSprotoObj, tok); ok {
		t.Fatal("Get after Take succeeded, expected false")
	}

	tok2 := reg.Put(KindSprotoObj, want)
	if !reg.Delete(KindSprotoObj, tok2) {
		t.Fatal("Delete live token returned false")
	}
	if reg.Delete(KindSprotoObj, tok2) {
		t.Fatal("Delete already-deleted token returned true")
	}
}

func TestStatTimeZeroStartAndOutsideDispatch(t *testing.T) {
	n, err := NewNode(Config{Threads: 1, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	dispatched := make(chan string, 1)
	n.svcMu.Lock()
	n.services["stat_probe"] = func() ServiceHandler {
		return &callbackService{onDispatch: func(a *Actor, _ *Message) {
			got, _ := n.Command(a, "STAT", "time")
			dispatched <- got
		}}
	}
	n.svcMu.Unlock()

	h, err := n.Launch("stat_probe", "")
	if err != nil {
		t.Fatal(err)
	}
	actor := n.handles.Grab(h)
	if actor == nil {
		t.Fatal("failed to grab launched actor")
	}
	defer actor.Release()

	// 1. Freshly launched actor outside dispatch uses -1 sentinel -> STAT time is "0".
	if got := actor.cpuStartNS.Load(); got != -1 {
		t.Fatalf("initial cpuStartNS = %d, want -1", got)
	}
	if got, ok := n.Command(actor, "STAT", "time"); !ok || got != "0" {
		t.Fatalf("outside dispatch STAT time = (%q, %v), want (\"0\", true)", got, ok)
	}

	// 2. Inside dispatch with zero starting CPU reading (e.g. Windows GetThreadTimes 0)
	//    must format as float ("0.000000" or elapsed), never disabled sentinel "0".
	actor.profile.Store(true)
	actor.cpuStartNS.Store(0)
	if got, ok := n.Command(actor, "STAT", "time"); !ok || got == "0" || !strings.Contains(got, ".") {
		t.Fatalf("zero-start enabled STAT time = (%q, %v), want float-formatted string", got, ok)
	}

	// 3. Negative elapsed delta clamps to "0.000000" (still formatted as enabled).
	actor.cpuStartNS.Store(math.MaxInt64)
	if got, ok := n.Command(actor, "STAT", "time"); !ok || got != "0.000000" {
		t.Fatalf("clamped zero-delta enabled STAT time = (%q, %v), want (\"0.000000\", true)", got, ok)
	}

	// 4. Explicitly disabled profile returns "0" even when cpuStartNS == 0.
	actor.profile.Store(false)
	actor.cpuStartNS.Store(0)
	if got, ok := n.Command(actor, "STAT", "time"); !ok || got != "0" {
		t.Fatalf("disabled profile STAT time = (%q, %v), want (\"0\", true)", got, ok)
	}

	// 5. Real dispatch with profile enabled formats inside dispatch and resets cpuStartNS to -1 after.
	actor.cpuStartNS.Store(-1)
	actor.profile.Store(true)
	if ret := n.Send(nil, 0, h, PTypeText, 1, []byte("ping")); ret < 0 {
		t.Fatalf("Send returned %d", ret)
	}
	select {
	case got := <-dispatched:
		if got == "0" || !strings.Contains(got, ".") {
			t.Fatalf("in-dispatch STAT time = %q, want float-formatted string", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stat_probe dispatch")
	}
	deadline := time.Now().Add(2 * time.Second)
	for actor.cpuStartNS.Load() != -1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := actor.cpuStartNS.Load(); got != -1 {
		t.Fatalf("post-dispatch cpuStartNS = %d, want -1", got)
	}
	if got, ok := n.Command(actor, "STAT", "time"); !ok || got != "0" {
		t.Fatalf("post-dispatch STAT time = (%q, %v), want (\"0\", true)", got, ok)
	}
}

func TestDispatchForwardSignal0DuringTokenAlloc(t *testing.T) {
	src := `
local s = require "spacenet.manager"
local c = require "spacenet.core"
local hits = 0
c.callback(function(typ, p, sz, sess, from)
	hits = hits + 1
	c.trash(p, sz)
	if sess ~= 0 then
		c.send(from, s.PTYPE_RESPONSE, sess, c.pack(hits))
	end
end, true)
s.register(".fwd_sig0")
`
	for _, jit := range []bool{false, true} {
		t.Run(fmt.Sprintf("jit=%v", jit), func(t *testing.T) {
			n, err := NewNode(Config{
				JIT:       jit,
				Threads:   3,
				Bootstrap: "snlua fwd_sig0",
				FS:        []fs.FS{fstest.MapFS{"service/fwd_sig0.lua": {Data: []byte(src)}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			if err := n.Start(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(3 * time.Second)
			for n.Handles().FindName("fwd_sig0") == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			call := func() (string, error) {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()
				v, err := n.CallLua(ctx, ".fwd_sig0", 12)
				return fmt.Sprint(v), err
			}
			if r, err := call(); err != nil || r != "[1]" {
				t.Fatalf("initial call = (%s, %v), want ([1], nil)", r, err)
			}

			srcID := n.bridgeActor.Handle()
			var drops atomic.Int32
			n.RegisterDropHandler(PTypeLua, func(m *Message) {
				if m.Source == srcID {
					drops.Add(1)
				}
			})
			n.RegisterDropHandler(84, func(m *Message) {
				if m.Payload == "evt" {
					drops.Add(1)
				}
			})

			sendSignalWhenBlocked := func(seq *atomic.Uint64, before uint64) {
				t.Helper()
				until := time.Now().Add(500 * time.Millisecond)
				for seq.Load() == before && time.Now().Before(until) {
					stdruntime.Gosched()
				}
				if seq.Load() == before {
					t.Error("allocation did not reach shard lock")
					return
				}
				n.Command(nil, "SIGNAL", ".fwd_sig0 0")
			}

			m := n.Msgs()
			idx := m.next.Load()
			lock := &m.shards[(idx+1)&tokenShardMask].mu
			lock.Lock()
			done := make(chan error, 1)
			go func() { _, err := call(); done <- err }()
			sendSignalWhenBlocked(&m.next, idx)
			lock.Unlock()
			rpcErr := <-done

			o := n.Objs()
			idx = o.next.Load()
			bar := &o.shards[(idx+1)&tokenShardMask].mu
			bar.Lock()
			n.PushTypedMessage(n.Handles().FindName("fwd_sig0"), Message{Type: 84, Payload: "evt"})
			sendSignalWhenBlocked(&o.next, idx)
			bar.Unlock()

			r, err := call()
			if err != nil {
				t.Fatalf("recovery call failed: %v", err)
			}
			n.Close()
			if rpcErr == nil || !strings.Contains(rpcErr.Error(), "PTYPE_ERROR") || r != "[2]" || drops.Load() != 2 || m.Count() != 0 || o.Count(KindSocketEvt) != 0 {
				t.Fatalf("rpcErr=%v recovery=%s drops=%d msgs=%d objs=%d", rpcErr, r, drops.Load(), m.Count(), o.Count(KindSocketEvt))
			}
		})
	}
}
