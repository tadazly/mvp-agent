package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func sampleAttachment() fileRef {
	return fileRef{ID: uuid(), Name: "sample.txt", SHA256: digest("test"), Size: 4}
}

func sampleTaskFiles(count int) task {
	t := newTask(uuid(), uuid(), "sample", "running")
	for range count {
		t.Attachments = append(t.Attachments, attachment{fileRef: sampleAttachment(), Ready: true, Shared: true, PeerReceived: true})
	}
	return t
}

func TestAttachmentCountAndBytesAreIndependent(t *testing.T) {
	job := sampleTaskFiles(127)
	for len(job.Attachments) < maxTaskFiles {
		refs := make([]fileRef, min(maxTaskFiles-len(job.Attachments), maxSendFiles))
		for i := range refs {
			refs[i] = sampleAttachment()
		}
		must(t, job.registerFiles(refs, false, true, false))
	}
	ref := job.Attachments[len(job.Attachments)-1].fileRef
	err := job.registerFiles([]fileRef{ref, sampleAttachment()}, false, true, true)
	if err == nil || !strings.Contains(err.Error(), "1024") || job.Attachments[len(job.Attachments)-1].Shared {
		t.Fatal("non-atomic count rejection")
	}
	must(t, job.registerFiles([]fileRef{ref}, false, true, true))
	if len(job.Attachments) != 1024 || !job.Attachments[1023].Shared {
		t.Fatal("forward counted twice")
	}
	empty := task{}
	big, other := sampleAttachment(), sampleAttachment()
	big.Size, other.Size = maxFileSize, maxFileSize
	must(t, empty.registerFiles([]fileRef{big, other}, true, true, false))
	if err := empty.registerFiles([]fileRef{sampleAttachment()}, true, true, false); err == nil || !strings.Contains(err.Error(), "32 GiB") {
		t.Fatal("missing capacity protection")
	}
	big.Size++
	if err := (&task{}).registerFiles([]fileRef{big}, true, true, false); err == nil {
		t.Fatal("oversized file")
	}
	if err := (&task{}).registerFiles(make([]fileRef, maxSendFiles+1), true, true, false); err == nil {
		t.Fatal("oversized batch")
	}
}

func TestAttachmentPagesRetainReportReferences(t *testing.T) {
	n := testNode(t)
	job := sampleTaskFiles(maxTaskFiles)
	job.ReportFiles = []string{job.Attachments[12].ID}
	job.WorkerReport = &report{AttachmentIDs: []string{job.Attachments[5].ID, job.Attachments[12].ID}}
	must(t, n.update(func(d *db) error { d.Local[job.ID] = job; return nil }))
	out := n.fileStatus(job)
	if len(out.Attachments) != maxSendFiles+2 || out.AttachmentCount != maxTaskFiles || out.AttachmentBytes != 4*maxTaskFiles ||
		out.NextAttachmentOffset == nil || *out.NextAttachmentOffset != 0 || out.Attachments[0].ID != job.Attachments[5].ID || out.Attachments[1].ID != job.Attachments[12].ID {
		t.Fatal("lost references or count")
	}
	index := 0
	for offset := out.NextAttachmentOffset; offset != nil; {
		if *offset != index {
			t.Fatal("pagination order")
		}
		result, err := n.invoke(t.Context(), "status", job.Origin, args{Task: job.ID, AttachmentOffset: offset})
		must(t, err)
		page := result.(task)
		for _, f := range page.Attachments {
			if f.ID != job.Attachments[index].ID || f.Path == "" || job.Attachments[index].Path != "" {
				t.Fatal("incorrect file or changed state")
			}
			index++
		}
		offset = page.NextAttachmentOffset
	}
	if index != maxTaskFiles {
		t.Fatal("incomplete listing")
	}
	if _, err := n.invoke(t.Context(), "status", uuid(), args{Task: job.ID, AttachmentOffset: new(int)}); err == nil {
		t.Fatal("foreign access")
	}
	if _, err := n.invoke(t.Context(), "status", job.Origin, args{Task: job.ID, AttachmentOffset: new(-1)}); err == nil {
		t.Fatal("negative offset")
	}
}

func TestNegotiatedAttachmentBudgetAndTransfer(t *testing.T) {
	h, c, hub, l := pairTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	job := sampleTaskFiles(127)
	peer := digest(l.Token)
	must(t, c.checkFilePeer(ctx, l))
	must(t, h.update(func(d *db) error { d.Tasks[job.ID] = assignment{Peer: peer, Task: job}; return nil }))
	local := job
	local.HostID = l.Pin
	must(t, c.update(func(d *db) error { d.Local[job.ID] = local; return nil }))
	source := snapshotWorkspace(t)
	var refs []fileRef
	for _, name := range []string{"one", "two"} {
		must(t, os.WriteFile(filepath.Join(source, name), []byte(name), 0600))
		ref, err := h.snapshot(ctx, source, job.ID, name, maxFileSize)
		must(t, err)
		refs = append(refs, ref)
	}
	a := args{Task: job.ID, Key: "new-files", Text: "results", Mode: "status_only", To: "origin"}
	if _, err := h.sendPrepared(hub, a, job.ID, refs); err == nil {
		t.Fatal("queued beyond old receiver's limit")
	}
	hd, _ := h.view()
	if len(hd.Pending) != 0 || len(hd.Tasks[job.ID].Task.Attachments) != 127 {
		t.Fatal("partial batch")
	}
	if _, err := c.sendPrepared(job.Origin, args{Task: job.ID, Key: "upload", Text: "more"}, job.ID, refs); err == nil {
		t.Fatal("old host accepted")
	}
	done := make(chan error, 1)
	go func() { done <- c.subscribe(ctx, l) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, ok := c.fileBudgets.Load("host/" + l.Pin); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing file capability")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for range 2 {
		_, err := h.sendPrepared(hub, a, job.ID, refs)
		must(t, err)
	}
	cd := waitState(t, c, func(d db) bool { return len(d.Local[job.ID].Attachments) == 129 })
	for _, f := range cd.Local[job.ID].Attachments[127:] {
		must(t, c.transferFile(ctx, fileJob{job.ID, job.Origin, f, l}))
		must(t, verifyFile(c.filePath(job.ID, f.fileRef), f.fileRef))
	}
	hd, _ = h.view()
	if hd.Tasks[job.ID].Task.Sequence != 1 || !slices.Equal(hd.Tasks[job.ID].Task.ReportFiles, fileIDs(refs)) {
		t.Fatal("duplicate or lost report")
	}
	h.noteFileBudget("peer/"+peer, "")
	if h.checkSharedBudget(hd.Tasks[job.ID].Task, "peer/"+peer) == nil {
		t.Fatal("stale capability")
	}
}

func BenchmarkAttachmentStatus(b *testing.B) {
	for _, count := range []int{127, 1024} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			n := node{dir: "data"}
			t := sampleTaskFiles(count)
			snapshot, err := json.Marshal(t)
			must(b, err)
			var output []byte
			for b.Loop() {
				output, err = json.Marshal(n.fileStatus(t))
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(snapshot)), "stored-B")
			b.ReportMetric(float64(len(output)), "reply-B")
		})
	}
}
