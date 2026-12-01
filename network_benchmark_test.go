package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// Use a fixed iteration count when comparing versions: each accepted task adds
// a durable record to the same host, as it does in a real session.
func BenchmarkLANMessage(b *testing.B) {
	_, _, _, l := pairTest(b)
	origin := uuid()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		m := submission{ID: uuid(), Task: uuid(), Origin: origin, Text: "prepare a report", New: true}
		must(b, post(context.Background(), pinned(l), l.URL, "/v1/send", l.Token, m, nil))
	}
}

func BenchmarkLANAttachment(b *testing.B) {
	host, client, _, l := pairTest(b)
	ctx := context.Background()
	must(b, client.checkFilePeer(ctx, l))
	project, err := workspace(b.TempDir())
	must(b, err)
	const size = 16 << 20
	const name = "sample.bin"
	must(b, os.WriteFile(filepath.Join(project, name), make([]byte, size), 0600))
	origin := uuid()
	b.SetBytes(size)
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		id := uuid()
		ref, err := client.snapshot(ctx, project, id, name, size)
		must(b, err)
		must(b, host.accept(digest(l.Token), submission{ID: uuid(), Task: id, Origin: origin, Text: "review file", New: true, Files: []fileRef{ref}}))
		must(b, client.update(func(d *db) error {
			t := newOriginTask(id, origin, l.Pin, "review file", "accepted")
			if err := t.registerFiles([]fileRef{ref}, true, true, false); err != nil {
				return err
			}
			d.Local[id] = t
			return nil
		}))
		d, _ := client.view()
		j := fileJob{id, origin, d.Local[id].Attachments[0], l}
		b.StartTimer()
		must(b, client.transferFile(ctx, j))
	}
}
