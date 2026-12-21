package ota

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeWS struct {
	mu     sync.Mutex
	frames []map[string]any
}

func (f *fakeWS) IsConnected() bool { return true }

func (f *fakeWS) SendMessage(message []byte) {
	var frame map[string]any
	_ = json.Unmarshal(message, &frame)
	f.mu.Lock()
	f.frames = append(f.frames, frame)
	f.mu.Unlock()
}

func (f *fakeWS) ofType(frameType string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()

	var out []map[string]any
	for _, frame := range f.frames {
		if frame["type"] == frameType {
			out = append(out, frame)
		}
	}
	return out
}

type gatedProcessor struct {
	started chan string
	release chan struct{}
}

func newGatedProcessor() *gatedProcessor {
	return &gatedProcessor{started: make(chan string, 16), release: make(chan struct{})}
}

func (g *gatedProcessor) process(id string, _ []byte) {
	g.started <- id
	<-g.release
}

func (g *gatedProcessor) next(t *testing.T) string {
	t.Helper()
	select {
	case id := <-g.started:
		return id
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a command to start")
		return ""
	}
}

func newTestQueue(t *testing.T, path string) (*CommandQueue, *fakeWS, *gatedProcessor) {
	t.Helper()
	ws := &fakeWS{}
	gate := newGatedProcessor()
	q := NewCommandQueue(path, ws, NewProgressReporter(ws), gate.process)
	return q, ws, gate
}

func command(id, service, action string) []byte {
	payload, _ := json.Marshal(map[string]any{
		"id":            id,
		"service_name":  service,
		"action":        action,
		"tag":           "v1.2.3",
		"env_variables": map[string]string{"SECRET": "value"},
	})
	return payload
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestQueueRunsCommandsInOrder(t *testing.T) {
	q, _, gate := newTestQueue(t, "")
	q.Start()

	q.Handle(command("a", "orchestrator", "upgrade"))
	q.Handle(command("b", "lumen", "upgrade"))
	q.Handle(command("c", "sensor", "restart"))

	for _, want := range []string{"a", "b", "c"} {
		if got := gate.next(t); got != want {
			t.Fatalf("started %q, want %q", got, want)
		}
		gate.release <- struct{}{}
	}
}

func TestQueueSnapshotOmitsPayload(t *testing.T) {
	q, ws, gate := newTestQueue(t, "")
	q.Start()

	q.Handle(command("a", "orchestrator", "upgrade"))
	gate.next(t)
	q.Handle(command("b", "lumen", "upgrade"))

	snapshot := q.Snapshot()
	if snapshot.Running == nil || snapshot.Running.ID != "a" || snapshot.Running.StartedAt == "" {
		t.Fatalf("running = %+v, want a with a start time", snapshot.Running)
	}
	if len(snapshot.Queued) != 1 || snapshot.Queued[0].ID != "b" || snapshot.Queued[0].Tag != "v1.2.3" {
		t.Fatalf("queued = %+v, want [b]", snapshot.Queued)
	}

	frames := ws.ofType("ota_queue")
	if len(frames) == 0 {
		t.Fatal("no ota_queue frames sent")
	}
	encoded, _ := json.Marshal(frames)
	if strings.Contains(string(encoded), "SECRET") || strings.Contains(string(encoded), "env_variables") {
		t.Fatalf("snapshot leaked the command payload: %s", encoded)
	}

	gate.release <- struct{}{}
	gate.next(t)
	gate.release <- struct{}{}
	waitFor(t, func() bool { return q.Snapshot().Running == nil })
}

func TestQueueCancelRemovesWaitingCommand(t *testing.T) {
	q, ws, gate := newTestQueue(t, "")
	q.Start()

	q.Handle(command("a", "orchestrator", "upgrade"))
	gate.next(t)
	q.Handle(command("b", "lumen", "upgrade"))
	q.Handle(command("c", "sensor", "upgrade"))

	q.Handle([]byte(`{"action":"cancel","id":"b"}`))
	q.Handle([]byte(`{"action":"cancel","id":"a"}`))

	snapshot := q.Snapshot()
	if snapshot.Running == nil || snapshot.Running.ID != "a" {
		t.Fatalf("running command was cancelled: %+v", snapshot.Running)
	}
	if len(snapshot.Queued) != 1 || snapshot.Queued[0].ID != "c" {
		t.Fatalf("queued = %+v, want [c]", snapshot.Queued)
	}

	cancelled := 0
	for _, frame := range ws.ofType("ota_progress") {
		if frame["status"] == "cancelled" {
			cancelled++
			if frame["id"] != "b" {
				t.Fatalf("cancelled frame for %v, want b", frame["id"])
			}
		}
	}
	if cancelled != 1 {
		t.Fatalf("got %d cancelled frames, want 1", cancelled)
	}

	gate.release <- struct{}{}
	if got := gate.next(t); got != "c" {
		t.Fatalf("started %q after cancel, want c", got)
	}
	gate.release <- struct{}{}
}

func TestQueueRejectsDuplicates(t *testing.T) {
	q, ws, gate := newTestQueue(t, "")
	q.Start()

	q.Handle(command("a", "orchestrator", "upgrade"))
	gate.next(t)
	q.Handle(command("b", "lumen", "upgrade"))
	q.Handle(command("b", "lumen", "upgrade"))
	q.Handle(command("c", "lumen", "upgrade"))
	q.Handle(command("d", "lumen", "restart"))

	snapshot := q.Snapshot()
	ids := []string{}
	for _, item := range snapshot.Queued {
		ids = append(ids, item.ID)
	}
	if strings.Join(ids, ",") != "b,d" {
		t.Fatalf("queued = %v, want [b d]", ids)
	}

	var rejected []any
	for _, frame := range ws.ofType("ota_progress") {
		if frame["status"] == "rejected" {
			rejected = append(rejected, frame["id"])
		}
	}
	if len(rejected) != 1 || rejected[0] != "c" {
		t.Fatalf("rejected = %v, want [c]", rejected)
	}

	gate.release <- struct{}{}
	gate.next(t)
	gate.release <- struct{}{}
	gate.next(t)
	gate.release <- struct{}{}
}

func TestQueueAssignsMissingIDs(t *testing.T) {
	q, _, gate := newTestQueue(t, "")
	q.Start()

	q.Handle([]byte(`{"service_name":"lumen","action":"restart"}`))
	if id := gate.next(t); len(id) != 16 {
		t.Fatalf("generated id %q, want 16 hex characters", id)
	}
	gate.release <- struct{}{}
}

func TestQueueIgnoresNonCommands(t *testing.T) {
	q, ws, _ := newTestQueue(t, "")

	q.Handle([]byte(`{"type":"info","message":"Ready"}`))
	q.Handle([]byte(`{"action":"upgrade"}`))

	if snapshot := q.Snapshot(); len(snapshot.Queued) != 0 {
		t.Fatalf("queued = %+v, want none", snapshot.Queued)
	}

	q.Handle([]byte(`{"action":"queue_status"}`))
	if len(ws.ofType("ota_queue")) != 1 {
		t.Fatal("queue_status did not send a snapshot")
	}
}

func TestQueuePersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent_queue.json")

	first, _, gate := newTestQueue(t, path)
	first.Start()
	first.Handle(command("a", "orchestrator", "upgrade"))
	gate.next(t)
	first.Handle(command("b", "lumen", "upgrade"))

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("queue file not written: %v", err)
	}
	if !strings.Contains(string(raw), `"b"`) {
		t.Fatalf("queue file missing pending command: %s", raw)
	}

	second, ws, gate2 := newTestQueue(t, path)
	second.Start()

	if got := gate2.next(t); got != "b" {
		t.Fatalf("restored queue started %q, want b", got)
	}

	second.Announce()

	var interrupted []any
	for _, frame := range ws.ofType("ota_progress") {
		if frame["status"] == "error" {
			interrupted = append(interrupted, frame["id"])
		}
	}
	if len(interrupted) != 1 || interrupted[0] != "a" {
		t.Fatalf("interrupted frames = %v, want [a]", interrupted)
	}

	second.Announce()
	errors := 0
	for _, frame := range ws.ofType("ota_progress") {
		if frame["status"] == "error" {
			errors++
		}
	}
	if errors != 1 {
		t.Fatalf("interrupted command reported %d times, want once", errors)
	}

	gate2.release <- struct{}{}
	waitFor(t, func() bool { return second.Snapshot().Running == nil })

	var state queueState
	raw, _ = os.ReadFile(path)
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("queue file unreadable: %v", err)
	}
	if state.Running != nil || len(state.Pending) != 0 {
		t.Fatalf("queue file not cleared: %s", raw)
	}
}
