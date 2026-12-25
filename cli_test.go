package main

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
)

// startFakeControl accepts one control request on socketPath and reports it.
func startFakeControl(t *testing.T, socketPath string) <-chan ControlRequest {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(socketPath), 0700); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(socketPath)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	reqs := make(chan ControlRequest, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			var req ControlRequest
			if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&req); err != nil {
				_ = conn.Close()
				continue
			}
			reqs <- req
			_ = json.NewEncoder(conn).Encode(ControlResponse{OK: true, Message: "ok"})
			_ = conn.Close()
		}
	}()
	return reqs
}

func TestRunShortcutResolvesPathToInstance(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	mountRoot := t.TempDir()
	mount := filepath.Join(mountRoot, "private")
	socket := defaultSocketPath("remote-private")
	reqs := startFakeControl(t, socket)

	if _, err := writeInstanceDescriptor(Config{Instance: "remote-private", Mount: mount, Socket: socket}); err != nil {
		t.Fatal(err)
	}

	if err := runShortcut("status", "", filepath.Join(mount, "Docs", "file.pdf")); err != nil {
		t.Fatalf("runShortcut: %v", err)
	}
	req := <-reqs
	if req.Cmd != "status" || req.Path != "Docs/file.pdf" {
		t.Fatalf("got request %+v, want status Docs/file.pdf", req)
	}
}

func TestRunShortcutExplicitSocketMapsAbsolutePath(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	mountRoot := t.TempDir()
	mount := filepath.Join(mountRoot, "work")
	socket := defaultSocketPath("work")
	reqs := startFakeControl(t, socket)

	if _, err := writeInstanceDescriptor(Config{Instance: "work", Mount: mount, Socket: socket}); err != nil {
		t.Fatal(err)
	}

	if err := runShortcut("list", socket, filepath.Join(mount, "a", "b")); err != nil {
		t.Fatalf("runShortcut: %v", err)
	}
	req := <-reqs
	if req.Cmd != "list" || req.Path != "a/b" {
		t.Fatalf("got request %+v, want list a/b", req)
	}
}

func TestRunShortcutRejectsUnknownPath(t *testing.T) {
	runtime := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	if err := runShortcut("status", "", "/definitely/not/a/mounted/path"); err == nil {
		t.Fatal("expected an error for a path without a matching instance")
	}
}
