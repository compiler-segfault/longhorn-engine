package rpc

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/longhorn/types/pkg/generated/enginerpc"

	"github.com/longhorn/longhorn-engine/pkg/replica"
	"github.com/longhorn/longhorn-engine/pkg/types"
	diskutil "github.com/longhorn/longhorn-engine/pkg/util/disk"
)

func TestReplicaGetWaitsForReload(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const size = 1024 * 1024
	newServer := func() *replica.Server {
		return replica.NewServer(ctx, dir, nil, diskutil.ReplicaSectorSize, true, false,
			types.MaximumTotalSnapshotCount, 0, false, "reload-test")
	}
	s := newServer()
	must(s.Create(size))
	must(s.Open(false, size))
	t.Cleanup(func() { must(s.Close()) })
	rpc := &ReplicaServer{s: s}

	// Prepare a newer snapshot chain on disk while the serving replica
	// still holds its previous chain in memory.
	onDisk := newServer()
	must(onDisk.Open(false, size))
	must(onDisk.Snapshot("synced", false, "", nil))
	must(onDisk.Close())
	const snapshot = "volume-snap-synced.img"
	old, err := rpc.ReplicaGet(ctx, &emptypb.Empty{})
	must(err)
	if _, exists := old.Replica.Disks[snapshot]; exists {
		t.Fatal("the serving replica already has the new snapshot")
	}

	// Hold the real reload in the metadata read until ReplicaGet is running.
	path := filepath.Join(dir, snapshot+diskutil.DiskMetadataSuffix)
	metadata, err := os.ReadFile(path)
	must(err)
	backup := filepath.Join(dir, "saved-metadata")
	must(os.Rename(path, backup))
	must(unix.Mkfifo(path, 0o600))
	reloaded := make(chan error, 1)
	go func() { reloaded <- s.Reload() }()
	writer, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK, 0)
	deadline := time.Now().Add(3 * time.Second)
	for err == unix.ENXIO && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
		writer, err = unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK, 0)
	}
	if err != nil {
		t.Fatalf("reload did not reach the snapshot metadata read: %v", err)
	}
	fifo := os.NewFile(uintptr(writer), path)
	t.Cleanup(func() { _ = fifo.Close() })

	type read struct {
		response *enginerpc.ReplicaGetResponse
		err      error
	}
	started := make(chan struct{})
	reads := make(chan read, 1)
	go func() {
		close(started)
		response, err := rpc.ReplicaGet(ctx, &emptypb.Empty{})
		reads <- read{response, err}
	}()
	<-started
	var result read
	returnedEarly := false
	select {
	case result = <-reads:
		returnedEarly = true
	case <-time.After(200 * time.Millisecond):
	}

	must(os.Rename(backup, path))
	_, err = fifo.Write(metadata)
	must(err)
	must(fifo.Close())
	select {
	case err := <-reloaded:
		must(err)
	case <-time.After(3 * time.Second):
		t.Fatal("reload did not finish after restoring the snapshot metadata")
	}
	if !returnedEarly {
		select {
		case result = <-reads:
		case <-time.After(3 * time.Second):
			t.Fatal("ReplicaGet did not finish after reload")
		}
	}
	must(result.err)
	if returnedEarly {
		t.Fatalf("ReplicaGet returned before reload with chain %v", result.response.Replica.Chain)
	}
	if _, exists := result.response.Replica.Disks[snapshot]; !exists || !slices.Contains(result.response.Replica.Chain, snapshot) {
		t.Fatalf("ReplicaGet omitted reloaded snapshot %s from its disks or chain", snapshot)
	}
}
