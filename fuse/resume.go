// Copyright 2026 the Go-FUSE Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fuse

import (
	"fmt"
	"syscall"
)

// ConnState is what a Server agreed with the kernel at INIT. The
// kernel sends INIT once per connection, so a Server taking over the
// connection of another one (ResumeServer) needs it. It is plain data:
// store it (for instance as JSON) next to the connection's file
// descriptor.
type ConnState struct {
	KernelSettings  InitIn
	NegotiatedFlags uint64
	// MaxWrite the kernel was told; the requests can be that large.
	MaxWrite int
}

// ConnState returns the state of the connection, for ResumeServer.
func (ms *Server) ConnState() ConnState {
	return ConnState{
		KernelSettings:  ms.kernelSettings,
		NegotiatedFlags: ms.negotiatedFlags,
		MaxWrite:        ms.opts.MaxWrite,
	}
}

func (s *ConnState) check() error {
	switch {
	case s.KernelSettings.Major != _FUSE_KERNEL_VERSION:
		return fmt.Errorf("protocol %d.%d, want %d.x", s.KernelSettings.Major, s.KernelSettings.Minor, _FUSE_KERNEL_VERSION)
	case s.KernelSettings.Minor < _MINIMUM_MINOR_VERSION:
		return fmt.Errorf("protocol 7.%d, want at least 7.%d", s.KernelSettings.Minor, _MINIMUM_MINOR_VERSION)
	case s.MaxWrite <= 0:
		return fmt.Errorf("no MaxWrite")
	}
	return nil
}

// ResumeServer serves a FUSE connection that another Server set up and
// that outlived it: fd is the connection's /dev/fuse descriptor (kept
// by a process that stays, such as systemd's file descriptor store, or
// passed on with exec or over a unix socket), state is the other
// Server's ConnState. No INIT is read. mountPoint is only used by
// Unmount and WaitMount, and may be empty.
//
// The Server owns fd, also when ResumeServer fails: it is closed then.
// A keeper that must hold on to the connection passes a duplicate.
//
// The kernel goes on with the node IDs and file handles it got from
// the previous server, so fs must answer for those. What the previous
// server read but did not answer is sent again after ResendNotify
// (call it once Serve runs), with two limits of the protocol:
//
//   - A request the previous server carried out but did not answer
//     comes again and is carried out twice: a MKDIR, for one, then
//     fails with EEXIST.
//   - FORGET and BATCH_FORGET take no answer, so those it read are
//     lost: their nodes keep a higher lookup count than the kernel
//     holds, and are never forgotten.
func ResumeServer(fs RawFileSystem, fd int, mountPoint string, state ConnState, opts *MountOptions) (*Server, error) {
	if err := state.check(); err != nil {
		syscall.Close(fd)
		return nil, fmt.Errorf("resume: connection state: %w", err)
	}
	var o MountOptions
	if opts != nil {
		o = *opts
	}
	// the kernel sends requests as large as it was told at INIT
	o.MaxWrite = state.MaxWrite
	ms := newServer(fs, &o)
	ms.mountPoint = mountPoint
	syscall.CloseOnExec(fd)
	var err error
	ms.fuseFD, err = ms.newFuseFD(fd)
	if err != nil {
		return nil, err
	}
	ms.protocolServer.writev = ms.fuseFD.writev
	ms.kernelSettings = state.KernelSettings
	ms.negotiatedFlags = state.NegotiatedFlags
	if ms.kernelSettings.Minor >= 13 {
		ms.setSplice()
	}
	close(ms.ready)
	ms.fileSystem.Init(ms)
	ms.fuseFD.loops.Add(1)
	return ms, nil
}
