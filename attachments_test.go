package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countUpload struct {
	http.RoundTripper
	body int64
	puts int
}

func (v *countUpload) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPut {
		v.body += r.ContentLength
		v.puts++
	}
	return v.RoundTripper.RoundTrip(r)
}

// sendAttachments resolves the chat workspace before passing it to snapshot.
func snapshotWorkspace(t *testing.T) string {
	t.Helper()
	root, err := workspace(t.TempDir())
	must(t, err)
	return root
}

func TestRemoteControlKeepsAttachmentSharingBoundary(t *testing.T) {
	host, _, _, l := pairTest(t)
	id, origin := uuid(), uuid()
	ref := fileRef{ID: uuid(), Name: "local-note.txt", Size: 1, SHA256: digest("x")}
	must(t, host.update(func(d *db) error {
		job := newTask(id, origin, "review files", "running")
		job.Worker = uuid()
		if err := job.registerFiles([]fileRef{ref}, false, true, false); err != nil {
			return err
		}
		d.Tasks[id] = assignment{Task: job, Peer: digest(l.Token)}
		return nil
	}))
	a := args{Task: id, Key: "reuse-file", Text: "review this file", To: "worker", Mode: "queue", AttachmentIDs: []string{ref.ID}}
	if _, err := host.hostControl(context.Background(), digest(l.Token), origin, a); !errors.Is(err, errAccess) {
		t.Fatal("remote caller reused an unshared host attachment", err)
	}
	must(t, host.update(func(d *db) error {
		job := d.Tasks[id]
		job.Task.Attachments[0].Shared = true
		d.Tasks[id] = job
		return nil
	}))
	result, err := host.hostControl(context.Background(), digest(l.Token), origin, a)
	must(t, err)
	if result.Status != "pending" {
		t.Fatal("shared attachment should await native admission", result)
	}
}

func TestFileResumeRoutesAndReceipts(t *testing.T) {
	ctx := context.Background()
	h, c, hub, l := pairTest(t)
	must(t, c.checkFilePeer(ctx, l))
	origin, id := uuid(), uuid()
	data := bytes.Repeat([]byte("01234567"), int(fileChunk/8)+49)
	source := snapshotWorkspace(t)
	name := "样本.bin"
	must(t, os.WriteFile(filepath.Join(source, name), data, 0600))
	ref, err := c.snapshot(ctx, source, id, name, maxFileSize)
	must(t, err)
	_, err = c.sendPrepared(origin, args{Key: "job", Text: "review the file", Files: []string{name}}, id, []fileRef{ref})
	must(t, err)
	cd, _ := c.view()
	postTask := func(m submission) { t.Helper(); must(t, post(ctx, pinned(l), l.URL, "/v1/send", l.Token, m, nil)) }
	postTask(cd.Outbox[0])
	postTask(cd.Outbox[0])
	hd, _ := h.view()
	if len(hd.deliveryHeads()) != 0 {
		t.Fatal("incomplete input woke dispatcher")
	}
	job := fileJob{id, origin, cd.Local[id].Attachments[0], l}
	first, err := job.request(ctx, pinned(l), http.MethodPut, bytes.NewReader(data[:fileChunk]), 0, fileChunk)
	must(t, err)
	first.Body.Close()
	wrong := job
	wrong.origin = uuid()
	if _, err := wrong.request(ctx, pinned(l), http.MethodHead, nil, 0, 0); err == nil {
		t.Fatal("foreign chat read upload offset")
	}
	reopened, err := openStore(c.dir)
	must(t, err)
	client := &node{dir: c.dir, store: reopened}
	conn := pinned(l)
	counter := &countUpload{RoundTripper: conn.Transport}
	conn.Transport = counter
	must(t, client.uploadFile(ctx, conn, job))
	if counter.body != ref.Size-fileChunk || counter.puts != 1 {
		t.Fatalf("resume sent %d in %d requests", counter.body, counter.puts)
	}
	must(t, client.uploadFile(ctx, conn, job))
	if counter.puts != 1 {
		t.Fatal("lost receipt resent verified bytes")
	}
	hd, _ = h.view()
	if len(hd.deliveryHeads()) != 1 || hd.deliveryHeads()[0].Thread != hub {
		t.Fatal("verified input did not release original event")
	}
	must(t, verifyFile(h.filePath(id, ref), ref))
	// A result with the same filename has a separate immutable identity.
	result, err := h.snapshot(ctx, source, id, name, maxFileSize)
	must(t, err)
	_, err = h.sendPrepared(hub, args{Task: id, Text: "file ready", Key: "reply", State: "done"}, id, []fileRef{result})
	must(t, err)
	hd, _ = h.view()
	var event envelope
	for _, p := range hd.Pending {
		if p.Peer != "" {
			event = p.Event
		}
	}
	must(t, client.receive(l, event))
	must(t, client.receive(l, event))
	local, _ := client.view()
	if len(local.deliveryHeads()) != 0 {
		t.Fatal("origin saw a partial result")
	}
	if hd.Tasks[id].Task.Attachments[1].PeerReceived {
		t.Fatal("metadata treated as file receipt")
	}
	back := fileJob{id, origin, local.Local[id].Attachments[1], l}
	_, err = back.request(ctx, pinned(l), http.MethodGet, nil, 0, result.Size)
	if err == nil {
		t.Fatal("oversized range accepted")
	}
	must(t, writeFilePart(client.partialPath(id, result), bytes.NewReader(data[:97]), 0, 97))
	must(t, client.transferFile(ctx, back))
	local, _ = client.view()
	hd, _ = h.view()
	if len(local.deliveryHeads()) != 1 || local.deliveryHeads()[0].Thread != origin || len(local.Pending) != 1 || !hd.Tasks[id].Task.Attachments[1].PeerReceived {
		t.Fatal("return or receipt routed incorrectly")
	}
	must(t, verifyFile(client.filePath(id, result), result))
	st := client.fileStatus(local.Local[id])
	if len(st.Attachments) != 2 || st.Attachments[0].Path == st.Attachments[1].Path || st.Attachments[1].Transferred != result.Size {
		t.Fatal("ambiguous local paths or transfer state")
	}
}

func TestFileIsolationEmptyAndDigestFailure(t *testing.T) {
	ctx := context.Background()
	h, c, hub, l := pairTest(t)
	must(t, c.checkFilePeer(ctx, l))
	origin, id := uuid(), uuid()
	source := snapshotWorkspace(t)
	must(t, os.WriteFile(filepath.Join(source, "empty"), nil, 0600))
	ref, err := c.snapshot(ctx, source, id, "empty", maxFileSize)
	must(t, err)
	create := submission{ID: uuid(), Task: id, Origin: origin, Text: "file", New: true, Files: []fileRef{ref}}
	must(t, h.accept(digest(l.Token), create))
	must(t, c.update(func(d *db) error {
		v := newOriginTask(id, origin, l.Pin, "file", "accepted")
		if err := v.registerFiles([]fileRef{ref}, true, true, false); err != nil {
			return err
		}
		d.Local[id] = v
		return nil
	}))
	d, _ := c.view()
	must(t, c.transferFile(ctx, fileJob{id, origin, d.Local[id].Attachments[0], l}))
	must(t, verifyFile(h.filePath(id, ref), ref))
	bad := fileRef{ID: uuid(), Name: "bad", Size: 3, SHA256: digest("abc")}
	must(t, h.accept(digest(l.Token), submission{ID: uuid(), Task: id, Origin: origin, Text: "more", Silent: true, Files: []fileRef{bad}}))
	j := fileJob{id, origin, attachment{fileRef: bad}, l}
	_, err = j.request(ctx, pinned(l), http.MethodPut, strings.NewReader("xyz"), 0, 3)
	if err == nil {
		t.Fatal("corrupt file confirmed")
	}
	size, err := partialSize(h.partialPath(id, bad))
	must(t, err)
	if size != 0 {
		t.Fatal("corrupt checkpoint persisted")
	}
	if _, err := os.Stat(h.filePath(id, bad)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("corrupt file published")
	}
	for _, name := range []string{"../report", `C:\report`, "nul.txt", "com¹.txt", "target:stream", "bad.", ".."} {
		ref := fileRef{ID: uuid(), Name: name, SHA256: digest("")}
		if h.accept(digest(l.Token), submission{ID: uuid(), Task: id, Origin: origin, Text: "more", Files: []fileRef{ref}}) == nil {
			t.Fatal("unsafe filename", name)
		}
	}
	other := testNode(t)
	_, err = other.snapshot(ctx, source, uuid(), h.filePath(id, ref), maxFileSize)
	if err == nil {
		t.Fatal("source escaped project")
	}
	if _, err = h.invoke(ctx, "send", hub, args{Task: uuid(), Text: "wrong task", Key: "x", AttachmentIDs: []string{ref.ID}}); err == nil {
		t.Fatal("forwarded foreign reference")
	}
}

func TestRecoverOnlyUncommittedSnapshots(t *testing.T) {
	n := testNode(t)
	root, id := snapshotWorkspace(t), uuid()
	must(t, os.WriteFile(filepath.Join(root, "sample"), []byte("snapshot"), 0600))
	keep, err := n.snapshot(context.Background(), root, id, "sample", maxFileSize)
	must(t, err)
	drop, err := n.snapshot(context.Background(), root, id, "sample", maxFileSize)
	must(t, err)
	must(t, n.update(func(d *db) error {
		v := newTask(id, uuid(), "task", "accepted")
		if err := v.registerFiles([]fileRef{keep}, true, true, false); err != nil {
			return err
		}
		d.Local[id] = v
		return nil
	}))
	s, err := openStore(n.dir)
	must(t, err)
	restarted := &node{dir: n.dir, store: s}
	must(t, restarted.recoverSnapshots())
	must(t, verifyFile(restarted.filePath(id, keep), keep))
	if _, err := os.Stat(restarted.filePath(id, drop)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan snapshot survived restart")
	}
	entries, err := os.ReadDir(filepath.Join(n.dir, "pending-snapshots"))
	must(t, err)
	if len(entries) > 0 {
		t.Fatal("unsettled snapshot markers", entries)
	}
}

func TestSteerWithNewFileUsesVerifiedSnapshotAndPinnedTurn(t *testing.T) {
	h, c, _, link := pairTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id, origin, worker, turn, event := uuid(), uuid(), uuid(), uuid(), uuid()
	project := t.TempDir()
	must(t, os.WriteFile(filepath.Join(project, "change.txt"), []byte("amended"), 0600))
	must(t, h.update(func(d *db) error {
		v := newTask(id, origin, "start", "running")
		v.Worker = worker
		d.Tasks[id] = assignment{Task: v, Peer: digest(link.Token)}
		d.Pending = []delivery{{Event: envelope{ID: event, Task: id, To: "worker"}, Thread: worker, Attempted: true, Admitted: true}}
		return nil
	}))
	must(t, c.update(func(d *db) error { d.Local[id] = newOriginTask(id, origin, link.Pin, "start", "running"); return nil }))
	var steers atomic.Int32
	for _, n := range []*node{h, c} {
		in, writes := io.Pipe()
		out, replies := io.Pipe()
		w := &wire{in: writes, calls: map[int64]chan rpcReply{}, done: make(chan struct{})}
		n.runtime.current = w
		go w.read(out)
		go func() {
			dec, enc := json.NewDecoder(in), json.NewEncoder(replies)
			for {
				var req struct {
					ID     int64
					Method string
					Params fields
				}
				if dec.Decode(&req) != nil {
					return
				}
				var val any
				switch req.Method {
				case "thread/read":
					val = fields{"thread": fields{"id": req.Params["threadId"], "cwd": project, "status": fields{"type": "active"}}}
				case "thread/turns/list":
					val = fields{"data": []fields{{"id": turn, "status": "inProgress", "items": []fields{{"type": "userMessage", "clientId": event}}}}}
				case "turn/steer":
					if req.Params["expectedTurnId"] != turn {
						t.Error("steered a replacement turn")
					}
					part := req.Params["input"].([]any)[0].(map[string]any)["text"].(string)
					_, raw, _ := strings.Cut(part, "\n")
					var msg envelope
					if json.Unmarshal([]byte(raw), &msg) != nil || len(msg.Files) != 1 || msg.Files[0].Path != h.filePath(id, msg.Files[0]) {
						t.Error("missing verified local path in steer")
					}
					steers.Add(1)
					val = fields{"turnId": turn}
				default:
					t.Error("unexpected method", req.Method)
					return
				}
				if enc.Encode(fields{"id": req.ID, "result": val}) != nil {
					return
				}
			}
		}()
		t.Cleanup(func() { writes.Close(); replies.Close(); <-w.done })
	}
	g, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, loop := range []func(context.Context){c.outgoing, c.transferFiles} {
		wg.Add(1)
		go func() { defer wg.Done(); loop(g) }()
	}
	defer func() { stop(); wg.Wait() }()
	a := args{Task: id, Text: "use the updated file", Key: "update", To: "worker", Mode: "steer", Turn: turn, Files: []string{"change.txt"}}
	out, err := c.invoke(ctx, "send", origin, a)
	must(t, err)
	if out.(controlResult).Status != "submitted" {
		t.Fatal(out)
	}
	for steers.Load() == 0 {
		d, changed := h.view()
		for _, p := range d.deliveryHeads() {
			if p.Steer != nil && d.Tasks[id].Task.filesReady(p.Event.Files) {
				_, err := h.deliver(ctx, p)
				must(t, err)
			}
		}
		if steers.Load() == 0 {
			select {
			case <-changed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	must(t, os.Remove(filepath.Join(project, "change.txt")))
	out, err = c.invoke(ctx, "send", origin, a)
	must(t, err)
	if out.(controlResult).Status != "submitted" || steers.Load() != 1 {
		t.Fatal("replayed live control", out)
	}
	d, _ := h.view()
	if len(d.Pending) != 2 || len(d.Tasks[id].Task.OriginUpdates) != 1 {
		t.Fatal("file delivery duplicated its input or task revision")
	}
}
