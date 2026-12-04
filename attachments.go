package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

func (a args) callTimeout() time.Duration {
	if len(a.Files) > 0 || (a.Mode == "steer" && len(a.AttachmentIDs) > 0) {
		return 30 * time.Minute
	}
	return 50 * time.Second
}

const (
	maxSendFiles          = 16
	legacyTaskFiles       = 128
	maxTaskFiles          = 1024
	maxFileSize     int64 = 16 << 30
	maxTaskSize     int64 = 32 << 30
	fileChunk       int64 = 4 << 20
)

// Path is populated only when presenting a verified file to a local chat.
type fileRef struct {
	ID     string `json:"attachmentId"`
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	Path   string `json:"localPath,omitempty"`
}

type attachment struct {
	fileRef
	FromOrigin   bool   `json:"fromOrigin,omitempty"`
	Ready        bool   `json:"localReady"`
	Shared       bool   `json:"sharedWithOrigin,omitempty"`
	PeerReceived bool   `json:"peerReceived"`
	Transferred  int64  `json:"transferredBytes,omitempty"`
	Error        string `json:"transferError,omitempty"`
}

func validFilename(name string) bool {
	if name == "" || len(name) > 220 || !utf8.ValidString(name) || name == "." || name == ".." ||
		strings.ContainsAny(name, "/\\:<>\"|?*") || strings.TrimRight(name, " .") != name {
		return false
	}
	for _, r := range name {
		if r < 32 || r == 127 {
			return false
		}
	}
	base, _, _ := strings.Cut(strings.ToUpper(name), ".")
	base = strings.TrimRight(base, " ")
	switch base {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return false
	}
	if strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT") {
		suffix := base[3:]
		if suffix != "" && strings.Contains("|0|1|2|3|4|5|6|7|8|9|¹|²|³|", "|"+suffix+"|") {
			return false
		}
	}
	return true
}

func fileIDs(refs []fileRef) []string {
	var ids []string
	for _, f := range refs {
		ids = append(ids, f.ID)
	}
	return ids
}

func validFileIDs(ids []string) bool {
	seen := map[string]bool{}
	for _, id := range ids {
		if !validID(id) || id != strings.ToLower(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

func (t task) fileIndex(id string) int {
	return slices.IndexFunc(t.Attachments, func(f attachment) bool { return f.ID == id })
}

func checkFileCount(current, added int) error {
	if added > 0 && current+added > maxTaskFiles {
		return fmt.Errorf("单任务最多 %d 个附件，已有 %d 个，本次新增 %d 个", maxTaskFiles, current, added)
	}
	return nil
}

func (t *task) registerFiles(refs []fileRef, origin, ready, shared bool) error {
	if len(refs) == 0 {
		return nil
	}
	if len(refs) > maxSendFiles || !validFileIDs(fileIDs(refs)) {
		return errors.New("附件数量或标识无效")
	}
	var total int64
	for _, f := range t.Attachments {
		total += f.Size
	}
	// Validate the whole batch before changing even the in-memory task.
	var indexes [maxSendFiles]int
	added := 0
	for j, f := range refs {
		if f.Path != "" || !validFilename(f.Name) || f.Size < 0 || f.Size > maxFileSize || !validKey(f.SHA256) || f.SHA256 != strings.ToLower(f.SHA256) {
			return errors.New("附件的名称、大小或 SHA-256 无效")
		}
		i := t.fileIndex(f.ID)
		indexes[j] = i
		if i < 0 {
			added++
			total += f.Size
			continue
		}
		old := &t.Attachments[i]
		if old.fileRef != f || origin && !old.FromOrigin && !old.Shared {
			return errAccess
		}
	}
	if err := checkFileCount(len(t.Attachments), added); err != nil {
		return err
	}
	if total > maxTaskSize {
		return fmt.Errorf("单任务附件合计超过 %d GiB", maxTaskSize>>30)
	}
	for j, f := range refs {
		i := indexes[j]
		if i < 0 {
			t.Attachments = append(t.Attachments, attachment{fileRef: f, FromOrigin: origin, Ready: ready, Shared: shared})
			continue
		}
		old := &t.Attachments[i]
		old.Ready = old.Ready || ready
		old.Shared = old.Shared || shared
	}
	return nil
}

func (t task) selectFiles(ids []string, remote bool) ([]fileRef, error) {
	if !validFileIDs(ids) {
		return nil, errors.New("无效或重复的附件标识")
	}
	var refs []fileRef
	for _, id := range ids {
		i := t.fileIndex(id)
		if i < 0 || remote && !t.Attachments[i].FromOrigin && !t.Attachments[i].Shared {
			return nil, errAccess
		}
		if !t.Attachments[i].Ready {
			return nil, errors.New("附件尚未在目标电脑完成校验")
		}
		refs = append(refs, t.Attachments[i].fileRef)
	}
	return refs, nil
}

func (t task) filesReady(refs []fileRef) bool {
	for _, f := range refs {
		i := t.fileIndex(f.ID)
		if i < 0 || !t.Attachments[i].Ready {
			return false
		}
	}
	return true
}

func (t task) originFiles() []fileRef {
	var refs []fileRef
	for _, f := range t.Attachments {
		if f.FromOrigin {
			refs = append(refs, f.fileRef)
		}
	}
	return refs
}

func (n *node) filePath(taskID string, f fileRef) string {
	return filepath.Join(n.dir, "attachments", taskID, f.ID, f.Name)
}
func (n *node) partialPath(taskID string, f fileRef) string {
	return filepath.Join(n.dir, "attachments", taskID, f.ID+".part")
}
func (n *node) localFileRefs(id string, refs []fileRef) []fileRef {
	local := slices.Clone(refs)
	for i := range local {
		local[i].Path = n.filePath(id, local[i])
	}
	return local
}

type transferProgress struct {
	bytes  int64
	detail string
}

func (n *node) fileStatus(t task) task {
	return n.filePage(t, nil)
}

// Keep small-task responses intact. On a large task preserve the last
// report references even when the reported files predate the latest page.
func (n *node) filePage(t task, offset *int) task {
	all := t.Attachments
	t.AttachmentCount = len(all)
	for _, f := range all {
		t.AttachmentBytes += f.Size
	}
	switch {
	case offset != nil:
		start := min(len(all), *offset)
		end := min(len(all), start+maxSendFiles)
		t.Attachments = slices.Clone(all[start:end])
		if end < len(all) {
			t.NextAttachmentOffset = &end
		}
	case len(all) > legacyTaskFiles:
		t.NextAttachmentOffset = new(int) // Full chronological list starts at 0.
		keep := map[string]bool{}
		for _, id := range t.ReportFiles {
			keep[id] = true
		}
		if t.WorkerReport != nil {
			for _, id := range t.WorkerReport.AttachmentIDs {
				keep[id] = true
			}
		}
		t.Attachments = make([]attachment, 0, maxSendFiles+len(keep))
		for i, f := range all {
			if i >= len(all)-maxSendFiles || keep[f.ID] {
				t.Attachments = append(t.Attachments, f)
			}
		}
	default:
		t.Attachments = slices.Clone(all)
	}
	for i := range t.Attachments {
		f := &t.Attachments[i]
		if f.Ready {
			f.Path = n.filePath(t.ID, f.fileRef)
		}
		if f.PeerReceived {
			f.Transferred = f.Size
		} else if v, ok := n.fileProgress.Load(t.ID + "/" + f.ID); ok {
			p := v.(transferProgress)
			f.Transferred, f.Error = p.bytes, p.detail
		} else if !f.Ready {
			if info, err := os.Stat(n.partialPath(t.ID, f.fileRef)); err == nil {
				f.Transferred = info.Size()
			}
		}
	}
	return t
}

func (n *node) sendAttachments(ctx context.Context, caller string, a args) (any, error) {
	if len(a.Files)+len(a.AttachmentIDs) > maxSendFiles || a.Task != "" && !validID(a.Task) || len(a.Key) == 0 || len(a.Key) > 160 || !validText(a.Text) {
		return nil, errors.New("附件需要有效的正文、requestId 和任务，每次最多 16 个文件")
	}
	if a.Mode == "interrupt" {
		return nil, errors.New("interrupt 立即停止当前回合，请单独发送附件")
	}
	if a.Mode == "steer" && !a.steersOrigin() {
		return n.steerFiles(ctx, caller, a)
	}
	d, _ := n.view()
	key := digest(caller + "\x00" + a.Task + "\x00" + a.Key)
	if old, ok := d.Receipts[key]; ok {
		if old.Fingerprint != signature(a) {
			return nil, errRequest
		}
		return n.sendPrepared(caller, a, old.Task, nil)
	}
	t := d.Local[a.Task]
	host, hosted := d.Tasks[a.Task]
	isHost := hosted && d.Host.Enabled && (caller == d.Host.Dispatcher || caller == host.Task.Worker)
	if isHost {
		t = host.Task
	} else {
		h, err := d.originHost(caller, a.Task, a.HostID)
		if err != nil {
			return nil, err
		}
		a.resolvedHost = h.Link.Pin
		if !h.Files {
			if err := n.checkFilePeer(ctx, h.Link); err != nil {
				return nil, err
			}
		}
	}
	refs, err := t.selectFiles(a.AttachmentIDs, false)
	if err != nil {
		return nil, err
	}
	if err := checkFileCount(len(t.Attachments), len(a.Files)); err != nil {
		return nil, err
	}
	target := a.Task
	if target == "" {
		target = uuid()
	}
	var created []fileRef
	defer func() {
		for _, f := range created {
			_ = n.settleSnapshot(target, f)
		}
	}()
	if len(a.Files) > 0 {
		info, err := n.runtime.info(ctx, caller)
		if err != nil {
			return nil, fmt.Errorf("读取发送聊天的工作目录: %w", err)
		}
		root, err := workspace(info.Cwd)
		if err != nil {
			return nil, err
		}
		if isHost {
			if _, err := allowedDir(d.Host.Workspace, root); err != nil {
				return nil, err
			}
		}
		var total int64
		for _, existing := range t.Attachments {
			total += existing.Size
		}
		for _, path := range a.Files {
			f, err := n.snapshot(ctx, root, target, path, maxTaskSize-total)
			if err != nil {
				return nil, err
			}
			created = append(created, f)
			refs = append(refs, f)
			total += f.Size
		}
	}
	return n.sendPrepared(caller, a, target, refs)
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func (n *node) snapshot(ctx context.Context, root, taskID, path string, budget int64) (fileRef, error) {
	var ref fileRef
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	full, err := filepath.EvalSymlinks(path)
	if err != nil {
		return ref, err
	}
	rel, err := filepath.Rel(root, full)
	if err != nil || !filepath.IsLocal(rel) {
		return ref, errors.New("请选择当前聊天工作目录中的文件")
	}
	private, err := filepath.EvalSymlinks(n.dir)
	if err != nil {
		return ref, err
	}
	if inside, err := filepath.Rel(private, full); err == nil && filepath.IsLocal(inside) {
		return ref, errors.New("插件私有目录中的附件请使用本任务的 attachmentIds 转交")
	}
	name := filepath.Base(path)
	if !validFilename(name) {
		return ref, errors.New("文件名不能在两端安全使用")
	}
	stat, err := os.Stat(full)
	if err != nil {
		return ref, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > maxFileSize || stat.Size() > budget {
		return ref, errors.New("请选择预算内的普通文件（单文件最多 16 GiB，单任务最多 32 GiB）")
	}
	src, err := os.OpenInRoot(root, rel)
	if err != nil {
		return ref, err
	}
	defer src.Close()
	before, err := src.Stat()
	if err != nil {
		return ref, err
	}
	if !os.SameFile(stat, before) || !before.Mode().IsRegular() || before.Size() != stat.Size() {
		return ref, errors.New("附件源文件已变更")
	}
	ref = fileRef{ID: uuid(), Name: name, Size: before.Size()}
	final := n.filePath(taskID, ref)
	dir := filepath.Dir(final)
	markerDir := filepath.Join(n.dir, "pending-snapshots")
	if err = os.MkdirAll(markerDir, 0700); err != nil {
		return ref, err
	}
	if err = saveJSON(filepath.Join(markerDir, ref.ID), snapshotOwner{taskID, name}); err != nil {
		return ref, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		_ = n.settleSnapshot(taskID, ref)
		return ref, err
	}
	output, err := os.OpenFile(final, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		_ = n.settleSnapshot(taskID, ref)
		return ref, err
	}
	h := sha256.New()
	count, err := io.Copy(io.MultiWriter(output, h), io.LimitReader(contextReader{ctx, src}, ref.Size+1))
	after, statErr := src.Stat()
	if err == nil && (statErr != nil || count != ref.Size || !after.ModTime().Equal(before.ModTime()) || after.Size() != ref.Size) {
		err = errors.New("附件在读取期间发生变化，请重新发送")
	}
	if err == nil {
		err = output.Sync()
	}
	if closeErr := output.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = syncDirectory(dir)
	}
	if err != nil {
		_ = n.settleSnapshot(taskID, ref)
		return ref, err
	}
	ref.SHA256 = hex.EncodeToString(h.Sum(nil))
	return ref, nil
}

// The marker precedes the first snapshot byte. After an exit between copying
// and committing a send, reclaim only the exact files created by that request.
type snapshotOwner struct{ Task, Name string }

func (n *node) settleSnapshot(taskID string, f fileRef) error {
	d, _ := n.view()
	if d.Local[taskID].fileIndex(f.ID) < 0 && d.Tasks[taskID].Task.fileIndex(f.ID) < 0 {
		path := n.filePath(taskID, f)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		_ = os.Remove(filepath.Dir(path))
	}
	return os.Remove(filepath.Join(n.dir, "pending-snapshots", f.ID))
}

func (n *node) recoverSnapshots() error {
	dir := filepath.Join(n.dir, "pending-snapshots")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !validID(entry.Name()) {
			continue
		}
		var owner snapshotOwner
		if err := readJSON(filepath.Join(dir, entry.Name()), &owner); err != nil {
			return err
		}
		if !validID(owner.Task) || !validFilename(owner.Name) {
			return errors.New("无效的附件暂存记录")
		}
		if err := n.settleSnapshot(owner.Task, fileRef{ID: entry.Name(), Name: owner.Name}); err != nil {
			return err
		}
	}
	return nil
}
