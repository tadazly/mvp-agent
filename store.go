package main

import (
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"
)

//go:embed plugins/mvp-agent/.codex-plugin/plugin.json
var manifestJSON []byte

var version = func() string {
	var m struct{ Version string }
	if err := json.Unmarshal(manifestJSON, &m); err != nil || m.Version == "" {
		panic("invalid plugin manifest")
	}
	return m.Version
}()

func secret() string {
	var data [32]byte
	rand.Read(data[:])
	return hex.EncodeToString(data[:])
}

func uuid() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func digest(value string) string {
	h := sha256.Sum256([]byte(value))
	return hex.EncodeToString(h[:])
}

func homeDir() (string, error) {
	if path := os.Getenv("MVP_AGENT_HOME"); path != "" {
		return filepath.Abs(path)
	}
	path, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(path, "mvp-agent"), nil
}

func atomicFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".saving-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func saveJSON(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return atomicFile(path, data)
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

type hostConfig struct {
	DispatchMode string `json:",omitempty"`
	Dispatcher   string
	Workspace    string
	Listen       string
	Enabled      bool
	AllowFrom    []netip.Prefix `json:",omitempty"`
}

type link struct {
	URL   string
	Pin   string
	Token string
}

type task struct {
	Rejected            []rejectedNotice `json:"rejectedMessages,omitempty"`
	ReviewedRevision    int              `json:"reviewedRevision,omitempty"`
	DispatchMode        string           `json:"dispatchMode,omitempty"` // Local status projection only.
	ID                  string           `json:"taskId"`
	HostID              string           `json:"hostId,omitempty"`
	Origin              string           `json:"originThreadId,omitempty"`
	Worker              string           `json:"workerThreadId,omitempty"`
	Goal                string           `json:"goal"`
	State               string           `json:"state"`
	Last                string           `json:"lastMessage"`
	LastSummary         string           `json:"lastSummary,omitempty"`
	LastReportRef       string           `json:"lastReportRef,omitempty"`
	Updated             time.Time        `json:"updatedAt"`
	WorkerReport        *report          `json:"workerReport,omitempty"`
	OriginUpdates       []originUpdate   `json:"originUpdates,omitempty"`
	NotificationsPaused bool             `json:"notificationsPaused,omitempty"`
	LastQueueRecovery   *queueRecovery   `json:"lastQueueRecovery,omitempty"`
	Sequence            uint64           `json:"reportSequence,omitempty"`
	ReportFiles         []string         `json:"reportAttachmentIds,omitempty"`
	Attachments         []attachment     `json:"attachments,omitempty"`

	Watches              []subagentWatch  `json:"subagentWatches,omitempty"`  // Dispatcher status response only.
	ReportDeliveries     []reportDelivery `json:"reportDeliveries,omitempty"` // Dispatcher status response only.
	AttachmentCount      int              `json:"attachmentCount,omitempty"`
	AttachmentBytes      int64            `json:"attachmentBytes,omitempty"`
	NextAttachmentOffset *int             `json:"nextAttachmentOffset,omitempty"`
}

type report struct {
	Kind          string    `json:"reportKind,omitempty"`
	Text          string    `json:"text"`
	Summary       string    `json:"summary,omitempty"`
	Updated       time.Time `json:"updatedAt"`
	AttachmentIDs []string  `json:"attachmentIds,omitempty"`
}

type originUpdate struct {
	Revision       int    `json:"revision"`
	Text           string `json:"text"`
	DeliveryStatus string `json:"deliveryStatus"`
}

func (t *task) addOriginUpdate(text, status string) int {
	rev := len(t.OriginUpdates) + 1
	t.OriginUpdates = append(t.OriginUpdates, originUpdate{rev, text, status})
	return rev
}

// The peer credential hash is durable host metadata, never part of a task response.
type assignment struct {
	Task         task
	ReportKeys   []string          `json:",omitempty"`
	Deliveries   []deliveryReceipt `json:",omitempty"`
	Peer         string
	WorkerPaused bool `json:",omitempty"`
}

type envelope struct {
	ReportKind         string        `json:"reportKind,omitempty"` // Local worker report only.
	ID                 string        `json:"eventId"`
	Task               string        `json:"taskId"`
	From               string        `json:"from"`
	To                 string        `json:"to"`
	Text               string        `json:"text"`
	Summary            string        `json:"summary,omitempty"`
	State              string        `json:"state,omitempty"`
	Mode               string        `json:"mode,omitempty"`
	ExpectedTurn       string        `json:"expectedTurnId,omitempty"`
	Sequence           uint64        `json:"sequence,omitempty"`
	SentAt             time.Time     `json:"sentAt,omitzero"`
	LatestOriginUpdate *originUpdate `json:"latestOriginUpdate,omitempty"`
	Files              []fileRef     `json:"attachments,omitempty"`
	NewTask            bool          `json:"newTask,omitempty"`

	Subagent *subagentRound `json:"subagent,omitempty"` // Local notifications only.

	senderName    string // Receiver's own pairing label, never accepted from the network.
	requireWorker bool   // Set only by the receiving host when building a local prompt.
}

type delivery struct {
	Event          envelope
	RemoteReport   string `json:",omitempty"` // Original wire ID, survives steer fallback and restart.
	DeliveryError  string `json:",omitempty"`
	Attempted      bool
	Admitted       bool
	ObservedTurn   string        `json:",omitempty"` // Matched to a user input, not proof of execution.
	ResumeWorker   bool          `json:",omitempty"`
	Thread         string        // Set for a local Codex queue.
	Peer           string        // Set for a return to a paired computer.
	ReturnKey      string        `json:",omitempty"` // Sender's receipt for a requested steer.
	Steer          *steerAttempt `json:",omitempty"` // Receiver's durable native attempt.
	OriginRevision int           `json:",omitempty"`
}

type submission struct {
	ID           string    `json:"messageId"`
	Task         string    `json:"taskId"`
	Origin       string    `json:"originThreadId"`
	Text         string    `json:"text"`
	New          bool      `json:"newTask,omitempty"`
	Files        []fileRef `json:"attachments,omitempty"`
	Silent       bool      `json:"silent,omitempty"`
	To           string    `json:"to,omitempty"`
	PreferSteer  bool      `json:"preferSteer,omitempty"`    // Local outbox only, negotiated via the submission URL.
	ExpectedTurn string    `json:"expectedTurnId,omitempty"` // Local outbox only, negotiated via the submission URL.
	RequestID    string    `json:"requestId,omitempty"`      // Local outbox only, preserves existing control receipts.
}

type receipt struct {
	Task, Fingerprint string
	Files             []string        `json:",omitempty"`
	Report            *reportDelivery `json:",omitempty"`
}
type controlReceipt struct {
	Fingerprint string
	Turn        string
	Status      string
	Detail      string `json:",omitempty"`
}
type inviteRecord struct {
	BlockedRenewals map[string]bool `json:",omitempty"`
	Expires         time.Time
	Paired          string
	ProofKey        string `json:",omitempty"`
}
type db struct {
	Host          hostConfig
	Hosts         map[string]pairedHost
	ChatHosts     map[string]string
	Link          *link `json:",omitempty"` // 0.4 state, consumed by openStore.
	Invites       map[string]inviteRecord
	Peers         map[string]bool
	PeerAddresses map[string]string `json:",omitempty"`
	FilePeers     map[string]bool   `json:",omitempty"`
	HostFiles     bool              `json:",omitempty"`
	Tasks         map[string]assignment
	Watches       map[string]watchRecord `json:",omitempty"` // Host-local, keyed by child turn.
	Local         map[string]task
	Receipts      map[string]receipt
	Controls      map[string]controlReceipt `json:",omitempty"`
	FileSteers    map[string]controlReceipt `json:",omitempty"`
	Received      map[string]bool
	OriginAcks    map[string]originAck `json:",omitempty"` // Unsent decisions keyed by host and remote event.
	OpenReports   map[string]string    `json:",omitempty"` // Wire event -> sender receipt key until admission.
	Outbox        []submission
	Rejected      map[string]submission `json:",omitempty"`
	Pending       []delivery
}

func emptyDB() db {
	return db{Hosts: map[string]pairedHost{}, ChatHosts: map[string]string{}, Invites: map[string]inviteRecord{}, Peers: map[string]bool{}, Tasks: map[string]assignment{}, Local: map[string]task{}, Receipts: map[string]receipt{}, Received: map[string]bool{}}
}

type store struct {
	mu      sync.Mutex
	data    db
	path    string
	changed chan struct{}
}

func openStore(dir string) (*store, error) {
	s := &store{data: emptyDB(), path: filepath.Join(dir, "state.json"), changed: make(chan struct{})}
	err := readJSON(s.path, &s.data)
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	if err == nil && s.data.Link != nil {
		s.data.migrateSingleHost()
	}
	return s, err
}

// Publish a transaction only after its complete snapshot is on disk.
func (s *store) update(f func(*db) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	encoded, err := json.Marshal(s.data)
	if err != nil {
		return err
	}
	var next db
	if err = json.Unmarshal(encoded, &next); err != nil {
		return err
	}
	if err = f(&next); err != nil {
		return err
	}
	if err = saveJSON(s.path, next); err != nil {
		return err
	}
	s.data = next
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}

// A published snapshot is immutable. Release the mutex before network or disk I/O.
func (s *store) view() (db, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data, s.changed
}

func decodeOne(r io.Reader, v any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}
