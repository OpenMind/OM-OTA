package ota

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"
)

const (
	queueFrameType    = "ota_queue"
	cancelAction      = "cancel"
	queueStatusAction = "queue_status"
)

// QueueItem describes a queued or running command in a queue snapshot.
type QueueItem struct {
	ID          string `json:"id"`
	ServiceName string `json:"service_name"`
	Action      string `json:"action"`
	Tag         string `json:"tag,omitempty"`
	QueuedAt    string `json:"queued_at"`
	StartedAt   string `json:"started_at,omitempty"`
}

type queueEntry struct {
	QueueItem
	Message json.RawMessage `json:"message"`
}

type queueSnapshot struct {
	Type      string      `json:"type"`
	Running   *QueueItem  `json:"running"`
	Queued    []QueueItem `json:"queued"`
	Timestamp string      `json:"timestamp"`
}

type queueState struct {
	Running *queueEntry   `json:"running,omitempty"`
	Pending []*queueEntry `json:"pending"`
}

// CommandQueue runs inbound OTA commands one at a time and reports its state.
type CommandQueue struct {
	mu          sync.Mutex
	cond        *sync.Cond
	running     *queueEntry
	pending     []*queueEntry
	interrupted *queueEntry

	path     string
	ws       wsSender
	progress *ProgressReporter
	process  func(id string, message []byte)
}

// NewCommandQueue creates a queue persisted at path that hands commands to process.
func NewCommandQueue(path string, ws wsSender, progress *ProgressReporter, process func(id string, message []byte)) *CommandQueue {
	q := &CommandQueue{
		path:     path,
		ws:       ws,
		progress: progress,
		process:  process,
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Start restores any persisted commands and launches the worker.
func (q *CommandQueue) Start() {
	q.load()
	go q.run()
}

// Handle accepts one inbound WebSocket message.
func (q *CommandQueue) Handle(message []byte) {
	var data map[string]any
	if err := json.Unmarshal(message, &data); err != nil {
		zap.S().Errorw("Failed to decode JSON message", "error", err)
		q.progress.SendProgressFor("", "", "", "decode_error", "Failed to decode message", 0)
		return
	}

	action := getString(data, "action")
	id := getString(data, "id")

	switch action {
	case "":
		return
	case queueStatusAction:
		q.Broadcast()
		return
	case cancelAction:
		q.Cancel(id)
		return
	}

	serviceName := getString(data, "service_name")
	if serviceName == "" {
		zap.S().Errorw("Invalid OTA message: missing service_name", "action", action)
		return
	}

	if id == "" {
		id = newCommandID()
	}

	q.Enqueue(&queueEntry{
		QueueItem: QueueItem{
			ID:          id,
			ServiceName: serviceName,
			Action:      action,
			Tag:         getString(data, "tag"),
			QueuedAt:    now(),
		},
		Message: append(json.RawMessage(nil), message...),
	})
}

// Enqueue adds a command unless it is already known or the same work is already waiting.
func (q *CommandQueue) Enqueue(entry *queueEntry) {
	q.mu.Lock()

	if q.knownLocked(entry.ID) {
		q.mu.Unlock()
		return
	}

	for _, waiting := range q.pending {
		if waiting.ServiceName == entry.ServiceName && waiting.Action == entry.Action {
			q.mu.Unlock()
			zap.S().Infow("Rejected duplicate OTA command", "id", entry.ID, "service", entry.ServiceName, "action", entry.Action)
			q.progress.SendProgressFor(entry.ID, entry.ServiceName, entry.Action, "rejected",
				fmt.Sprintf("%s %s is already queued", entry.Action, entry.ServiceName), 0)
			return
		}
	}

	q.pending = append(q.pending, entry)
	q.persistLocked()
	q.cond.Signal()
	q.mu.Unlock()

	zap.S().Infow("Queued OTA command", "id", entry.ID, "service", entry.ServiceName, "action", entry.Action)
	q.Broadcast()
}

// Cancel removes a waiting command. A running command cannot be cancelled.
func (q *CommandQueue) Cancel(id string) {
	q.mu.Lock()

	var removed *queueEntry
	for i, waiting := range q.pending {
		if waiting.ID == id {
			removed = waiting
			q.pending = append(q.pending[:i:i], q.pending[i+1:]...)
			break
		}
	}

	if removed != nil {
		q.persistLocked()
	}
	q.mu.Unlock()

	if removed != nil {
		zap.S().Infow("Cancelled OTA command", "id", id, "service", removed.ServiceName, "action", removed.Action)
		q.progress.SendProgressFor(removed.ID, removed.ServiceName, removed.Action, "cancelled",
			fmt.Sprintf("Cancelled %s %s", removed.Action, removed.ServiceName), 0)
	}

	q.Broadcast()
}

// Announce reports a command interrupted by a restart and broadcasts the queue.
func (q *CommandQueue) Announce() {
	q.mu.Lock()
	interrupted := q.interrupted
	q.interrupted = nil
	q.mu.Unlock()

	if interrupted != nil {
		q.progress.SendProgressFor(interrupted.ID, interrupted.ServiceName, interrupted.Action, "error",
			"Interrupted by an OTA restart", 0)
	}

	q.Broadcast()
}

// Broadcast sends the current queue snapshot.
func (q *CommandQueue) Broadcast() {
	if q.ws == nil || !q.ws.IsConnected() {
		return
	}

	payload, err := json.Marshal(q.Snapshot())
	if err != nil {
		zap.S().Warnw("Failed to encode queue snapshot", "error", err)
		return
	}

	q.ws.SendMessage(payload)
}

// Snapshot returns the queue state without command payloads.
func (q *CommandQueue) Snapshot() queueSnapshot {
	q.mu.Lock()
	defer q.mu.Unlock()

	snapshot := queueSnapshot{
		Type:      queueFrameType,
		Queued:    make([]QueueItem, 0, len(q.pending)),
		Timestamp: now(),
	}

	if q.running != nil {
		item := q.running.QueueItem
		snapshot.Running = &item
	}

	for _, waiting := range q.pending {
		snapshot.Queued = append(snapshot.Queued, waiting.QueueItem)
	}

	return snapshot
}

func (q *CommandQueue) run() {
	for {
		q.mu.Lock()
		for len(q.pending) == 0 {
			q.cond.Wait()
		}

		entry := q.pending[0]
		q.pending = q.pending[1:]
		entry.StartedAt = now()
		q.running = entry
		q.persistLocked()
		q.mu.Unlock()

		q.Broadcast()

		q.process(entry.ID, entry.Message)

		q.mu.Lock()
		q.running = nil
		q.persistLocked()
		q.mu.Unlock()

		q.Broadcast()
	}
}

func (q *CommandQueue) knownLocked(id string) bool {
	if q.running != nil && q.running.ID == id {
		return true
	}

	for _, waiting := range q.pending {
		if waiting.ID == id {
			return true
		}
	}

	return false
}

func (q *CommandQueue) load() {
	if q.path == "" {
		return
	}

	raw, err := os.ReadFile(q.path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		zap.S().Warnw("Failed to read OTA queue file", "path", q.path, "error", err)
		return
	}

	var state queueState
	if err := json.Unmarshal(raw, &state); err != nil {
		zap.S().Warnw("Ignoring unreadable OTA queue file", "path", q.path, "error", err)
		return
	}

	q.mu.Lock()
	q.pending = state.Pending
	q.interrupted = state.Running
	q.persistLocked()
	q.mu.Unlock()

	zap.S().Infow("Restored OTA queue", "pending", len(state.Pending), "interrupted", state.Running != nil)
}

func (q *CommandQueue) persistLocked() {
	if q.path == "" {
		return
	}

	payload, err := json.Marshal(queueState{Running: q.running, Pending: q.pending})
	if err != nil {
		zap.S().Warnw("Failed to encode OTA queue", "error", err)
		return
	}

	dir := filepath.Dir(q.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		zap.S().Warnw("Failed to create OTA queue directory", "path", dir, "error", err)
		return
	}

	tmp, err := os.CreateTemp(dir, filepath.Base(q.path)+".*.tmp")
	if err != nil {
		zap.S().Warnw("Failed to write OTA queue", "path", q.path, "error", err)
		return
	}

	_, writeErr := tmp.Write(payload)
	closeErr := tmp.Close()
	if writeErr != nil || closeErr != nil {
		_ = os.Remove(tmp.Name())
		zap.S().Warnw("Failed to write OTA queue", "path", q.path, "error", errors.Join(writeErr, closeErr))
		return
	}

	if err := os.Rename(tmp.Name(), q.path); err != nil {
		_ = os.Remove(tmp.Name())
		zap.S().Warnw("Failed to replace OTA queue", "path", q.path, "error", err)
	}
}

func newCommandID() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

func now() string {
	return time.Now().UTC().Format(isoTimestampLayout)
}
