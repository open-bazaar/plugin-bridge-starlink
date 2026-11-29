package starlink_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type starlinkCall struct {
	Number  int64          `json:"number"`
	Request map[string]any `json:"request"`
}

type reportedEvent struct {
	Sequence  int64          `json:"sequence"`
	RunID     string         `json:"run_id"`
	EventType string         `json:"event_type"`
	Payload   map[string]any `json:"payload"`
}

type mockStarlinkServer struct {
	token string
	ln    net.Listener
	srv   *http.Server
	url   string

	mu             sync.Mutex
	nextCall       int64
	calls          []starlinkCall
	rawExtraCalls  []map[string]any
	callNotify     chan struct{}
	answers        map[int64]map[string]any
	badAnnounceHit atomic.Int64
	events         []reportedEvent
	unauthCount    atomic.Int64
	announceFails  atomic.Int32
}

func startMockStarlinkOnAddr(t *testing.T, addr, token string) *mockStarlinkServer {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen %s: %v", addr, err)
	}
	m := &mockStarlinkServer{
		token:      token,
		ln:         ln,
		url:        "http://" + ln.Addr().String(),
		callNotify: make(chan struct{}, 16),
		answers:    make(map[int64]map[string]any),
	}
	m.srv = &http.Server{Handler: http.HandlerFunc(m.handle)}
	go func() {
		_ = m.srv.Serve(ln)
	}()
	return m
}

func (m *mockStarlinkServer) Close() {
	_ = m.srv.Close()
	_ = m.ln.Close()
}

func (m *mockStarlinkServer) enqueueCall(method string, params map[string]any) int64 {
	m.mu.Lock()
	m.nextCall++
	num := m.nextCall
	m.calls = append(m.calls, starlinkCall{
		Number: num,
		Request: map[string]any{
			"method": method,
			"params": params,
		},
	})
	m.mu.Unlock()
	select {
	case m.callNotify <- struct{}{}:
	default:
	}
	return num
}

func (m *mockStarlinkServer) waitAnswer(t *testing.T, num int64, timeout time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		ans, ok := m.answers[num]
		m.mu.Unlock()
		if ok {
			return ans
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for starlink announce/%d", num)
	return nil
}

func (m *mockStarlinkServer) waitEventType(t *testing.T, eventType string, timeout time.Duration) reportedEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		for _, ev := range m.events {
			if ev.EventType == eventType {
				m.mu.Unlock()
				return ev
			}
		}
		m.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	t.Fatalf("timed out waiting for reported event %q; saw %+v", eventType, m.events)
	return reportedEvent{}
}

func (m *mockStarlinkServer) reportedEvents() []reportedEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]reportedEvent(nil), m.events...)
}

func (m *mockStarlinkServer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+m.token {
		m.unauthCount.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/starlink/v1/")
	switch {
	case r.Method == http.MethodGet && p == "listen":
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		deadline := time.Now().Add(500 * time.Millisecond)
		for {
			m.mu.Lock()
			var due []any
			if len(m.rawExtraCalls) > 0 {
				for _, raw := range m.rawExtraCalls {
					due = append(due, raw)
				}
				m.rawExtraCalls = nil
			}
			for _, c := range m.calls {
				if c.Number > after {
					due = append(due, c)
				}
			}
			m.mu.Unlock()
			if len(due) > 0 || time.Now().After(deadline) {
				if due == nil {
					due = []any{}
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"calls": due})
				return
			}
			select {
			case <-m.callNotify:
			case <-r.Context().Done():
				return
			case <-time.After(30 * time.Millisecond):
			}
		}

	case r.Method == http.MethodPut && strings.HasPrefix(p, "announce/"):
		if m.announceFails.Add(-1) >= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("temporary outage"))
			return
		}
		num, err := strconv.ParseInt(strings.TrimPrefix(p, "announce/"), 10, 64)
		if err != nil || num <= 0 {
			m.badAnnounceHit.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var ans map[string]any
		_ = json.Unmarshal(raw, &ans)
		m.mu.Lock()
		m.answers[num] = ans
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodPost && p == "report":
		var batch struct {
			RunID  string          `json:"run_id"`
			Events []reportedEvent `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var maxSeq int64
		m.mu.Lock()
		for _, ev := range batch.Events {
			m.events = append(m.events, ev)
			if ev.Sequence > maxSeq {
				maxSeq = ev.Sequence
			}
		}
		m.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"run_id":   batch.RunID,
			"sequence": maxSeq,
		})

	default:
		http.NotFound(w, r)
	}
}

func setupStarlinkHome(t *testing.T, bcnBin string) string {
	t.Helper()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	zipPath := filepath.Join(tmp, "bridge-starlink.zip")
	packagePluginDir(t, "..", zipPath)
	installPluginZip(t, bcnBin, homeDir, zipPath)
	allowLocalhostOverride(t, homeDir, "bridge-starlink")
	return homeDir
}

func TestPackageManifestAndInspect(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	tmp := t.TempDir()
	zipPath := filepath.Join(tmp, "plugin.zip")
	entries := packagePluginDir(t, "..", zipPath)

	for _, name := range []string{"plugin.toml", "index.lua", "LICENSE"} {
		if !slices.Contains(entries, name) {
			t.Fatalf("packaged plugin.zip missing %q; entries=%v", name, entries)
		}
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry, "tests/") || strings.HasPrefix(entry, ".github/") {
			t.Fatalf("packaged plugin.zip leaked excluded file %q", entry)
		}
	}

	homeDir := filepath.Join(tmp, "home")
	installPluginZip(t, bcnBin, homeDir, zipPath)
	out := runBCN(t, bcnBin, homeDir, nil, "plugin", "list")
	if !strings.Contains(out, "bridge-starlink") || !strings.Contains(out, "enabled") {
		t.Fatalf("unexpected plugin list:\n%s", out)
	}
}

func TestStarlinkRemoteCallsReportingAndErrorScope(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	homeDir := setupStarlinkHome(t, bcnBin)
	const secretToken = "sl-test-token-do-not-leak-01"

	srv := startMockStarlinkOnAddr(t, "127.0.0.1:0", secretToken)
	defer srv.Close()

	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-1",
		Server:           srv.url,
		Token:            secretToken,
		ReportIntervalMs: 250,
	}})
	node := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node.log"))
	defer func() { _ = node.Stop() }()

	// 1. Report loop delivers node.started audit event.
	startedEv := srv.waitEventType(t, "node.started", 15*time.Second)
	if startedEv.Sequence <= 0 || startedEv.RunID == "" {
		t.Fatalf("unexpected node.started reported event: %+v", startedEv)
	}

	// 2. Allowed hostApi call (node.info) returns ok: true + version.
	c1 := srv.enqueueCall("node.info", map[string]any{})
	ans1 := srv.waitAnswer(t, c1, 15*time.Second)
	if ans1["ok"] != true {
		t.Fatalf("expected node.info ok=true, got %+v", ans1)
	}
	res1, _ := ans1["result"].(map[string]any)
	if res1 == nil || fmt.Sprint(res1["version"]) == "" {
		t.Fatalf("expected node.info version in result, got %+v", ans1)
	}

	// 3. Allowed hostApi call (plugins.list) includes bridge-starlink.
	c2 := srv.enqueueCall("plugins.list", map[string]any{})
	ans2 := srv.waitAnswer(t, c2, 15*time.Second)
	if ans2["ok"] != true {
		t.Fatalf("expected plugins.list ok=true, got %+v", ans2)
	}

	// 4. Disallowed scope outside permissions.hostApi returns ok: false cleanly.
	c3 := srv.enqueueCall("forbidden.secret_method", map[string]any{})
	ans3 := srv.waitAnswer(t, c3, 15*time.Second)
	if ans3["ok"] != false {
		t.Fatalf("expected forbidden method to fail, got %+v", ans3)
	}

	// 5. Announce retry survives transient 503 outage and delivers answer.
	srv.announceFails.Store(2)
	c4 := srv.enqueueCall("agents.list", map[string]any{})
	ans4 := srv.waitAnswer(t, c4, 20*time.Second)
	if ans4["ok"] != true {
		t.Fatalf("expected agents.list ok=true after announce retries, got %+v", ans4)
	}

	_ = node.Stop()
	if strings.Contains(node.LogText(), secretToken) {
		t.Fatalf("starlink token leaked into node.log")
	}
}

func TestStarlinkOfflineBufferingAndMultipleServers(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	homeDir := setupStarlinkHome(t, bcnBin)
	const secretToken = "sl-multi-token-02"

	// Reserve a port for server 2, close it so server 2 starts DOWN.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	downAddr := ln.Addr().String()
	_ = ln.Close()

	srv1 := startMockStarlinkOnAddr(t, "127.0.0.1:0", secretToken)
	defer srv1.Close()

	writeStarlinkConfig(t, homeDir, []bridgeEntry{
		{ID: "starlink-1", Server: srv1.url, Token: secretToken, ReportIntervalMs: 250},
		{ID: "starlink-2", Server: "http://" + downAddr, Token: secretToken, ReportIntervalMs: 250},
	})
	node := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node.log"))
	defer func() { _ = node.Stop() }()

	// Server 1 receives node.started and answers calls immediately while server 2 is offline.
	srv1.waitEventType(t, "node.started", 15*time.Second)
	c1 := srv1.enqueueCall("node.info", map[string]any{})
	if ans := srv1.waitAnswer(t, c1, 15*time.Second); ans["ok"] != true {
		t.Fatalf("srv1 node.info failed: %+v", ans)
	}

	// Bring server 2 online later; buffered events arrive without loss and calls work.
	srv2 := startMockStarlinkOnAddr(t, downAddr, secretToken)
	defer srv2.Close()

	srv2.waitEventType(t, "node.started", 20*time.Second)
	c2 := srv2.enqueueCall("node.info", map[string]any{})
	if ans := srv2.waitAnswer(t, c2, 20*time.Second); ans["ok"] != true {
		t.Fatalf("srv2 node.info failed: %+v", ans)
	}
}

func TestStarlinkTokenEnvPrecedenceAnd401Stop(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	homeDir := setupStarlinkHome(t, bcnBin)
	const realToken = "sl-env-token-03"

	srv := startMockStarlinkOnAddr(t, "127.0.0.1:0", realToken)
	defer srv.Close()

	// 1. tokenEnv resolves from environment variable.
	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-env",
		Server:           srv.url,
		TokenEnv:         "STARLINK_TEST_TOKEN",
		ReportIntervalMs: 250,
	}})
	node1 := startBCNNode(t, bcnBin, homeDir, map[string]string{
		"STARLINK_TEST_TOKEN": realToken,
	}, filepath.Join(t.TempDir(), "node-env.log"))
	c1 := srv.enqueueCall("node.info", map[string]any{})
	if ans := srv.waitAnswer(t, c1, 15*time.Second); ans["ok"] != true {
		_ = node1.Stop()
		t.Fatalf("tokenEnv call failed: %+v", ans)
	}
	_ = node1.Stop()
	if strings.Contains(node1.LogText(), realToken) {
		t.Fatalf("tokenEnv leaked into node-env.log")
	}

	// 2. Explicit token takes precedence over tokenEnv.
	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-prec",
		Server:           srv.url,
		Token:            realToken,
		TokenEnv:         "STARLINK_TEST_TOKEN",
		ReportIntervalMs: 250,
	}})
	node2 := startBCNNode(t, bcnBin, homeDir, map[string]string{
		"STARLINK_TEST_TOKEN": "wrong-env-token",
	}, filepath.Join(t.TempDir(), "node-prec.log"))
	c2 := srv.enqueueCall("node.info", map[string]any{})
	if ans := srv.waitAnswer(t, c2, 15*time.Second); ans["ok"] != true {
		_ = node2.Stop()
		t.Fatalf("explicit token precedence failed: %+v", ans)
	}
	_ = node2.Stop()

	// 3. 401 stops the bridge cleanly instead of infinite retry storm.
	srv.unauthCount.Store(0)
	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-401",
		Server:           srv.url,
		Token:            "rejected:token",
		ReportIntervalMs: 250,
	}})
	node3 := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node-401.log"))
	defer func() { _ = node3.Stop() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && srv.unauthCount.Load() == 0 {
		time.Sleep(100 * time.Millisecond)
	}
	if srv.unauthCount.Load() == 0 {
		t.Fatalf("expected bridge to hit server and receive 401")
	}
	// After 401 triggers stop(), count must stabilize quickly (no retry storm).
	time.Sleep(1500 * time.Millisecond)
	afterStop := srv.unauthCount.Load()
	time.Sleep(1500 * time.Millisecond)
	if later := srv.unauthCount.Load(); later > afterStop {
		t.Fatalf("bridge kept retrying after 401 stop (before=%d, after=%d)", afterStop, later)
	}
}

func TestStarlinkCursorBoundToRunIdAcrossRestartAndFinalNodeStoppedFlush(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	homeDir := setupStarlinkHome(t, bcnBin)
	const secretToken = "sl-restart-cursor-token-04"

	srv := startMockStarlinkOnAddr(t, "127.0.0.1:0", secretToken)
	defer srv.Close()

	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-restart",
		Server:           srv.url,
		Token:            secretToken,
		ReportIntervalMs: 250,
	}})

	// Run 1: start node, verify node.started arrives, and trigger graceful shutdown.
	node1 := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node-run1.log"))
	started1 := srv.waitEventType(t, "node.started", 15*time.Second)
	if started1.RunID == "" || started1.Sequence <= 0 {
		_ = node1.Stop()
		t.Fatalf("unexpected run1 node.started: %+v", started1)
	}

	// Trigger graceful shutdown via admin IPC (works cleanly on Unix and Windows) so
	// host publishes node.stopped before bridge.stop() flushes it. Wait for node.stopped
	// before calling node1.Stop() so Windows does not force-kill during graceful teardown.
	if err := node1.adminCall("node.shutdown", map[string]any{}, nil); err != nil {
		_ = node1.Stop()
		t.Fatalf("node1 admin node.shutdown: %v", err)
	}
	stopped1 := srv.waitEventType(t, "node.stopped", 10*time.Second)
	select {
	case waitErr := <-node1.done:
		node1.done <- waitErr
	case <-time.After(10 * time.Second):
	}
	_ = node1.Stop()
	if stopped1.RunID != started1.RunID {
		t.Fatalf("expected node.stopped for run1 %q, got %+v", started1.RunID, stopped1)
	}
	if stopped1.Sequence <= started1.Sequence {
		t.Fatalf("expected run1 node.stopped seq (%d) > node.started seq (%d)", stopped1.Sequence, started1.Sequence)
	}

	// Run 2: restart node on the SAME homeDir (persisted KV has run1's higher sequence).
	// Run 2 starts with a new run_id and EventBus seq reset to 1: node.started MUST arrive!
	node2 := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node-run2.log"))
	defer func() { _ = node2.Stop() }()

	deadline := time.Now().Add(15 * time.Second)
	var started2 *reportedEvent
	for time.Now().Before(deadline) {
		for _, ev := range srv.reportedEvents() {
			if ev.EventType == "node.started" && ev.RunID != started1.RunID {
				copyEv := ev
				started2 = &copyEv
				break
			}
		}
		if started2 != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if started2 == nil {
		t.Fatalf("run2 node.started was skipped across restart (stale cursor bug)! events=%+v", srv.reportedEvents())
	}
	if started2.Sequence > stopped1.Sequence {
		t.Fatalf("expected run2 node.started sequence (%d) to reset <= run1 stopped seq (%d)", started2.Sequence, stopped1.Sequence)
	}
}

func TestStarlinkErrorClassificationValidationAndLinkTransitions(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	homeDir := setupStarlinkHome(t, bcnBin)
	const secretToken = "sl-parity-token-05"

	srv := startMockStarlinkOnAddr(t, "127.0.0.1:0", secretToken)
	defer srv.Close()

	writeStarlinkConfig(t, homeDir, []bridgeEntry{{
		ID:               "starlink-parity",
		Server:           srv.url,
		Token:            secretToken,
		ReportIntervalMs: 250,
	}})

	node := startBCNNode(t, bcnBin, homeDir, nil, filepath.Join(t.TempDir(), "node-parity.log"))
	defer func() { _ = node.Stop() }()

	srv.waitEventType(t, "node.started", 15*time.Second)

	// 1. Disallowed/unexposed method returns LookupError (not flattened "Error").
	c1 := srv.enqueueCall("forbidden.unexposed_method", map[string]any{})
	ans1 := srv.waitAnswer(t, c1, 15*time.Second)
	if ans1["ok"] != false {
		t.Fatalf("expected ok=false for forbidden method, got %+v", ans1)
	}
	errObj, _ := ans1["error"].(map[string]any)
	if errObj == nil || errObj["type"] != "LookupError" {
		t.Fatalf("expected error.type=LookupError for unexposed method, got %+v", ans1)
	}

	// 2. Malformed calls (missing number, bad params with monotonic number) are ignored without PUT announce/0.
	srv.mu.Lock()
	srv.nextCall++
	badNum := srv.nextCall
	srv.rawExtraCalls = append(srv.rawExtraCalls,
		map[string]any{"request": map[string]any{"method": "node.info", "params": map[string]any{}}},
		map[string]any{"number": badNum, "request": map[string]any{"method": "node.info", "params": "not-an-object"}},
	)
	srv.mu.Unlock()
	c2 := srv.enqueueCall("node.info", map[string]any{})
	ans2 := srv.waitAnswer(t, c2, 15*time.Second)
	if ans2["ok"] != true {
		t.Fatalf("expected valid call after malformed entries to succeed, got %+v", ans2)
	}
	if hits := srv.badAnnounceHit.Load(); hits != 0 {
		t.Fatalf("expected 0 invalid announce/0 calls, got %d", hits)
	}

	// 3. Transient announce 503 outage logs starlink.failed then starlink.recovered on retry success.
	srv.announceFails.Store(1)
	c3 := srv.enqueueCall("agents.list", map[string]any{})
	ans3 := srv.waitAnswer(t, c3, 15*time.Second)
	if ans3["ok"] != true {
		t.Fatalf("expected agents.list to recover after 503, got %+v", ans3)
	}
	var logBuf strings.Builder
	logBuf.WriteString(node.LogText())
	if entries, err := os.ReadDir(filepath.Join(homeDir, "logs")); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			if raw, err := os.ReadFile(filepath.Join(homeDir, "logs", entry.Name())); err == nil {
				logBuf.WriteByte('\n')
				logBuf.Write(raw)
			}
		}
	}
	logText := logBuf.String()
	if !strings.Contains(logText, "starlink.failed") || !strings.Contains(logText, "starlink.recovered") {
		t.Fatalf("expected starlink.failed and starlink.recovered log transitions, got:\n%s", logText)
	}
}
