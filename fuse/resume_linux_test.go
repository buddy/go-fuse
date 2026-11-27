// Copyright 2026 the Go-FUSE Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fuse

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// The server of a connection dies (kill -9) while the connection
// stays open elsewhere, as in systemd's file descriptor store; a new
// server takes it over (ResumeServer) and has the requests the dead
// one read sent again (ResendNotify). The processes using the mount
// see no error: an open file, a working directory, a read in flight.

const resumeChildEnv = "GOFUSE_RESUME_CHILD"

func TestMain(m *testing.M) {
	if mode := os.Getenv(resumeChildEnv); mode != "" {
		resumeChild(mode)
		return
	}
	os.Exit(m.Run())
}

// inoFS serves a directory with the inode numbers of its files as node
// IDs, so a new server knows the node IDs the kernel has from the
// previous one by walking the directory again. File handles are not
// used: every request names its node.
type inoFS struct {
	RawFileSystem
	root string
	// slow: reads of the file "slow" wait for it (forever in the
	// first server, which is killed while one waits), after creating
	// the file slowMark
	slow     chan struct{}
	slowMark string

	mu    sync.Mutex
	paths map[uint64]string
}

func newInoFS(root string, slow chan struct{}, slowMark string) *inoFS {
	fs := &inoFS{RawFileSystem: NewDefaultRawFileSystem(), root: root, slow: slow, slowMark: slowMark, paths: map[uint64]string{FUSE_ROOT_ID: root}}
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err == nil && p != root {
			fs.paths[info.Sys().(*syscall.Stat_t).Ino] = p
		}
		return nil
	})
	return fs
}

func (fs *inoFS) path(node uint64) (string, bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	p, ok := fs.paths[node]
	return p, ok
}

func (fs *inoFS) Lookup(cancel <-chan struct{}, header *InHeader, name string, out *EntryOut) Status {
	dir, ok := fs.path(header.NodeId)
	if !ok {
		return Status(syscall.ESTALE)
	}
	p := filepath.Join(dir, name)
	var st syscall.Stat_t
	if err := syscall.Lstat(p, &st); err != nil {
		return ToStatus(err)
	}
	fs.mu.Lock()
	fs.paths[st.Ino] = p
	fs.mu.Unlock()
	out.NodeId = st.Ino
	out.Attr.FromStat(&st)
	out.Attr.Ino = st.Ino
	// no caching: every access asks the server
	out.SetEntryTimeout(0)
	out.SetAttrTimeout(0)
	return OK
}

func (fs *inoFS) GetAttr(cancel <-chan struct{}, in *GetAttrIn, out *AttrOut) Status {
	p, ok := fs.path(in.NodeId)
	if !ok {
		return Status(syscall.ESTALE)
	}
	var st syscall.Stat_t
	if err := syscall.Lstat(p, &st); err != nil {
		return ToStatus(err)
	}
	out.FromStat(&st)
	out.Ino = in.NodeId
	out.SetTimeout(0)
	return OK
}

func (fs *inoFS) Open(cancel <-chan struct{}, in *OpenIn, out *OpenOut) Status {
	if _, ok := fs.path(in.NodeId); !ok {
		return Status(syscall.ESTALE)
	}
	out.OpenFlags = FOPEN_DIRECT_IO
	return OK
}

func (fs *inoFS) Read(cancel <-chan struct{}, in *ReadIn, buf []byte) (ReadResult, Status) {
	p, ok := fs.path(in.NodeId)
	if !ok {
		return nil, Status(syscall.ESTALE)
	}
	if filepath.Base(p) == "slow" && fs.slow != nil {
		_ = os.WriteFile(fs.slowMark, nil, 0o600)
		<-fs.slow
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, ToStatus(err)
	}
	defer f.Close()
	n, _ := f.ReadAt(buf, int64(in.Offset))
	return ReadResultData(buf[:n]), OK
}

func (fs *inoFS) OpenDir(cancel <-chan struct{}, in *OpenIn, out *OpenOut) Status {
	if _, ok := fs.path(in.NodeId); !ok {
		return Status(syscall.ESTALE)
	}
	return OK
}

func (fs *inoFS) ReadDir(cancel <-chan struct{}, in *ReadIn, out *DirEntryList) Status {
	p, ok := fs.path(in.NodeId)
	if !ok {
		return Status(syscall.ESTALE)
	}
	entries, err := os.ReadDir(p)
	if err != nil {
		return ToStatus(err)
	}
	for i := int(in.Offset); i < len(entries); i++ {
		info, err := entries[i].Info()
		if err != nil {
			continue
		}
		st := info.Sys().(*syscall.Stat_t)
		if !out.AddDirEntry(DirEntry{Name: entries[i].Name(), Mode: st.Mode, Ino: st.Ino, Off: uint64(i + 1)}) {
			break
		}
	}
	return OK
}

// resumeChild is a server process: the connection is fd 3. init: the
// first server, which takes INIT and writes the ConnState to the file
// GOFUSE_RESUME_STATE; resume: the next one, started ahead, which takes
// over when told on its stdin. Errors end it with exit status 1.
func resumeChild(mode string) {
	root, stateFile := os.Getenv("GOFUSE_RESUME_ROOT"), os.Getenv("GOFUSE_RESUME_STATE")
	opts := &MountOptions{Name: "resume", DisabledCapabilities: CAP_READDIRPLUS}
	fail := func(what string) {
		os.Stderr.WriteString("resume child (" + mode + "): " + what + "\n")
		os.Exit(1)
	}
	var srv *Server
	var err error
	if mode == "init" {
		srv, err = NewServer(newInoFS(root, make(chan struct{}), os.Getenv("GOFUSE_RESUME_SLOW_MARK")), "/dev/fd/3", opts)
		if err == nil {
			data, _ := json.Marshal(srv.ConnState())
			// written aside and moved in: the test reads it once it is there
			if err = os.WriteFile(stateFile+".tmp", data, 0o600); err == nil {
				err = os.Rename(stateFile+".tmp", stateFile)
			}
		}
	} else {
		var b [1]byte
		if _, err := os.Stdin.Read(b[:]); err != nil {
			// the test ended without a takeover
			os.Exit(0)
		}
		var state ConnState
		data, rerr := os.ReadFile(stateFile)
		if rerr == nil {
			rerr = json.Unmarshal(data, &state)
		}
		if err = rerr; err == nil {
			srv, err = ResumeServer(newInoFS(root, nil, ""), 3, "", state, opts)
		}
	}
	if err != nil {
		fail(err.Error())
	}
	go srv.Serve()
	if mode == "resume" {
		if st := srv.ResendNotify(); !st.Ok() {
			fail("ResendNotify: " + st.String())
		}
	}
	select {}
}

// lockedBuffer collects a process's output while it runs, to be read meanwhile.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func TestResumeAfterTheServerDied(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	root, mnt, tmp := t.TempDir(), t.TempDir(), t.TempDir()
	for p, data := range map[string]string{"f": "hello world", "d/g": "in d", "slow": "late but there"} {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(root, p)), 0o755)
		if err := os.WriteFile(filepath.Join(root, p), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	opts := &MountOptions{Name: "resume", MaxWrite: defaultMaxWrite}
	fd, err := mountDirect(mnt, opts, make(chan error, 1))
	if err != nil {
		t.Skipf("mount: %v", err)
	}
	// The connection's keeper: this process, as systemd's fd store would
	// be. Closed last (the cleanups run in reverse), with the servers gone:
	// the connection goes, and whatever still waits on it fails, so the
	// files of the mount can be closed then (a close waits for the reads
	// going on, which may wait for a server that is gone).
	conn := os.NewFile(uintptr(fd), "/dev/fuse")
	var opened []*os.File
	t.Cleanup(func() {
		_ = syscall.Unmount(mnt, syscall.MNT_DETACH)
		conn.Close()
		for _, f := range opened {
			f.Close()
		}
	})
	stateFile, slowMark := filepath.Join(tmp, "state.json"), filepath.Join(tmp, "slow-held")

	// a server process; died is closed when it ends
	start := func(mode string, stdin *os.File) (cmd *exec.Cmd, died chan struct{}) {
		cmd = exec.Command(os.Args[0], "-test.run=^$")
		cmd.Env = append(os.Environ(), resumeChildEnv+"="+mode, "GOFUSE_RESUME_ROOT="+root,
			"GOFUSE_RESUME_STATE="+stateFile, "GOFUSE_RESUME_SLOW_MARK="+slowMark)
		cmd.ExtraFiles = []*os.File{conn}
		cmd.Stdin = stdin
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		died = make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(died)
		}()
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			<-died
		})
		return cmd, died
	}
	// waitFor polls cond until it holds; a server that ends meanwhile fails the test
	waitFor := func(what string, cond func() bool, died chan struct{}) {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if cond() {
				return
			}
			select {
			case <-died:
				t.Fatalf("the server ended while waiting for %s", what)
			default:
			}
		}
		t.Fatalf("timed out waiting for %s", what)
	}

	// The next server is started now, while this process has nothing of
	// the mount open: an exec closes the files it inherits, and closing a
	// FUSE file waits for the server (FLUSH), which would be the very
	// server being started.
	resumeIn, tellResume, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tellResume.Close() })
	_, secondDied := start("resume", resumeIn)
	resumeIn.Close()

	first, firstDied := start("init", nil)
	// nothing of the mount is touched before the first server is up: with
	// no server, it would wait
	waitFor("the first server's state", func() bool { return fileExists(stateFile) }, firstDied)
	var state ConnState
	if data, err := os.ReadFile(stateFile); err != nil || json.Unmarshal(data, &state) != nil {
		t.Fatalf("the first server's state: %v", err)
	}
	if !state.KernelSettings.SupportsNotify(NOTIFY_RESEND) {
		t.Skipf("the kernel has no NOTIFY_RESEND (protocol 7.%d, 7.40 needed)", state.KernelSettings.Minor)
	}
	if data, err := os.ReadFile(filepath.Join(mnt, "f")); err != nil || string(data) != "hello world" {
		t.Fatalf("through the first server: %q %v", data, err)
	}

	// a process with its working directory in the mount
	var shOut lockedBuffer
	sh := exec.Command("sh", "-c", "cd "+filepath.Join(mnt, "d")+" && while true; do cat g >/dev/null || echo FAIL; sleep 0.02; done")
	sh.Stdout, sh.Stderr = &shOut, &shOut
	// its own process group, killed whole: a cat left waiting on the mount
	// would hold the output pipe, and Wait with it
	sh.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	sh.WaitDelay = time.Second
	if err := sh.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-sh.Process.Pid, syscall.SIGKILL)
		_ = sh.Wait()
	})
	// an open file
	f, err := os.Open(filepath.Join(mnt, "f"))
	if err != nil {
		t.Fatal(err)
	}
	opened = append(opened, f)
	// reads all the time, through the kill and the takeover
	var reads, failed atomic.Int64
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		buf := make([]byte, 5)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if n, err := f.ReadAt(buf, 0); err != nil || string(buf[:n]) != "hello" {
				failed.Add(1)
			}
			reads.Add(1)
			time.Sleep(5 * time.Millisecond)
		}
	}()
	// a read the first server has taken, and never answers: only a resend
	// brings it to the next server
	slow := make(chan string, 1)
	go func() {
		data, err := os.ReadFile(filepath.Join(mnt, "slow"))
		if err != nil {
			slow <- "error: " + err.Error()
			return
		}
		slow <- string(data)
	}()
	waitFor("the first server to hold the read of slow", func() bool { return fileExists(slowMark) }, firstDied)

	_ = first.Process.Kill()
	<-firstDied
	// no server for a while: the requests wait in the kernel
	time.Sleep(300 * time.Millisecond)
	_, _ = tellResume.Write([]byte{1})

	select {
	case got := <-slow:
		if got != "late but there" {
			t.Fatalf("the read in flight at the kill: %q", got)
		}
	case <-secondDied:
		t.Fatal("the next server ended")
	case <-time.After(10 * time.Second):
		t.Fatal("the read in flight at the kill never came back")
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	<-readerDone
	if n := failed.Load(); n != 0 {
		t.Errorf("%d of %d reads of the open file failed", n, reads.Load())
	}
	if strings.Contains(shOut.String(), "FAIL") || strings.Contains(shOut.String(), "not connected") {
		t.Errorf("the shell with its working directory in the mount: %q", shOut.String())
	}
	if data, err := os.ReadFile(filepath.Join(mnt, "d", "g")); err != nil || string(data) != "in d" {
		t.Fatalf("through the next server: %q %v", data, err)
	}
	t.Logf("%d reads of the open file through the takeover, none failed", reads.Load())
}

// fdClosed: fd is not open any more.
func fdClosed(fd int) bool {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0)
	return errno == syscall.EBADF
}

func TestResumeServerChecksTheState(t *testing.T) {
	good := ConnState{KernelSettings: InitIn{Major: 7, Minor: 40}, MaxWrite: defaultMaxWrite}
	for name, state := range map[string]ConnState{
		"empty":       {},
		"no MaxWrite": {KernelSettings: good.KernelSettings},
		"old":         {KernelSettings: InitIn{Major: 7, Minor: 1}, MaxWrite: defaultMaxWrite},
	} {
		var p [2]int
		if err := syscall.Pipe(p[:]); err != nil {
			t.Fatal(err)
		}
		syscall.Close(p[1])
		if _, err := ResumeServer(NewDefaultRawFileSystem(), p[0], "", state, nil); err == nil {
			t.Errorf("%s: resumed", name)
		}
		if !fdClosed(p[0]) {
			t.Errorf("%s: the fd is left open", name)
			syscall.Close(p[0])
		}
	}

	// a valid state, no mountpoint: WaitMount does not look for one
	var p [2]int
	if err := syscall.Pipe(p[:]); err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(p[1])
	srv, err := ResumeServer(NewDefaultRawFileSystem(), p[0], "", good, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.WaitMount(); err != nil {
		t.Errorf("WaitMount without a mountpoint: %v", err)
	}
	if st := srv.ResendNotify(); st == ENOSYS {
		t.Errorf("ResendNotify on protocol 7.40: %v", st)
	}
	srv.fuseFD.close()
}
