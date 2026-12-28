package store

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sync/errgroup"
)

const crashDirEnv = "STORE_CRASH_DIR"

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func create(t *testing.T, s *Store) *Writer {
	t.Helper()
	w, err := s.Create()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func put(s *Store, content []byte) (Object, error) {
	w, err := s.Create()
	if err != nil {
		return Object{}, err
	}
	defer w.Abort()
	if _, err := w.Write(content); err != nil {
		return Object{}, err
	}
	return w.Commit()
}

func hashOf(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func checkCounts(t *testing.T, s *Store, objects, tmp int) {
	t.Helper()
	if got := names(t, s.objects); len(got) != objects {
		t.Errorf("objects holds %v, want %d files", got, objects)
	}
	if got := names(t, s.tmp); len(got) != tmp {
		t.Errorf("tmp holds %v, want %d files", got, tmp)
	}
}

func checkContent(t *testing.T, s *Store, content []byte) {
	t.Helper()
	path, err := s.Path(hashOf(content))
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("object %s holds %d bytes that differ from the %d written", hashOf(content), len(got), len(content))
	}
}

func TestCommitNamesContentByItsHash(t *testing.T) {
	// A missing parent shows that Open creates the whole path.
	s := open(t, filepath.Join(t.TempDir(), "data", "store"))
	content := make([]byte, 200_000)
	for i := range content {
		content[i] = byte(i * 7 / 3)
	}

	w := create(t, s)
	defer w.Abort()
	for rest, size := content, 0; len(rest) > 0; size = size*3 + 1 {
		n := min(size, len(rest))
		if written, err := w.Write(rest[:n]); err != nil || written != n {
			t.Fatalf("Write = %d, %v, want %d", written, err, n)
		}
		rest = rest[n:]
	}
	checkCounts(t, s, 0, 1)

	object, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if want := (Object{Hash: hashOf(content), SizeBytes: int64(len(content))}); object != want {
		t.Errorf("Commit = %+v, want %+v", object, want)
	}
	checkContent(t, s, content)
	checkCounts(t, s, 1, 0)

	info, err := os.Stat(filepath.Join(s.objects, object.Hash))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Errorf("object mode = %v, want read-only", info.Mode().Perm())
	}
}

func TestFinishedWriter(t *testing.T) {
	s := open(t, t.TempDir())

	aborted := create(t, s)
	if _, err := aborted.Write([]byte("dropped")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := aborted.Abort(); err != nil {
			t.Errorf("Abort = %v", err)
		}
	}
	checkCounts(t, s, 0, 0)
	if _, err := aborted.Commit(); err == nil {
		t.Error("Commit after Abort succeeded")
	}
	checkCounts(t, s, 0, 0)

	committed := create(t, s)
	if _, err := committed.Write([]byte("kept")); err != nil {
		t.Fatal(err)
	}
	if _, err := committed.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := committed.Commit(); err == nil {
		t.Error("second Commit succeeded")
	}
	if err := committed.Abort(); err != nil {
		t.Errorf("Abort after Commit = %v", err)
	}
	if _, err := committed.Write([]byte("late")); err == nil {
		t.Error("Write after Commit succeeded")
	}
	checkContent(t, s, []byte("kept"))
	checkCounts(t, s, 1, 0)
}

func TestConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	// Two stores on one directory stand in for two processes.
	stores := []*Store{open(t, dir), open(t, dir)}
	const distinct, copies = 6, 6
	content := func(i int) []byte { return bytes.Repeat(fmt.Appendf(nil, "object %d\n", i), 1000) }

	var group errgroup.Group
	for i := range distinct * copies {
		group.Go(func() error {
			want := content(i % distinct)
			object, err := put(stores[i%len(stores)], want)
			if err == nil && object.Hash != hashOf(want) {
				err = fmt.Errorf("writer %d got hash %s", i, object.Hash)
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}

	checkCounts(t, stores[0], distinct, 0)
	for i := range distinct {
		checkContent(t, stores[0], content(i))
	}
}

func TestCommitRepairsDamagedObject(t *testing.T) {
	s := open(t, t.TempDir())
	content := []byte("the original bytes")
	object, err := put(s, content)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(s.objects, object.Hash)
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("rot"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := put(s, content); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, content)
	checkCounts(t, s, 1, 0)
}

func TestPathRejectsUnknownAndMalformedHashes(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	object, err := put(s, []byte("present"))
	if err != nil {
		t.Fatal(err)
	}
	// A real file that a careless join would reach.
	if err := os.WriteFile(filepath.Join(dir, "x"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	for _, hash := range []string{
		"", "../x", object.Hash[:63], object.Hash + "0", strings.ToUpper(object.Hash),
		"../objects/" + object.Hash, strings.Repeat("g", 64), hashOf([]byte("absent")),
	} {
		if path, err := s.Path(hash); path != "" || !errors.Is(err, ErrNotFound) {
			t.Errorf("Path(%q) = %q, %v, want ErrNotFound", hash, path, err)
		}
	}
}

func TestFailedWriteIsNotPublished(t *testing.T) {
	s := open(t, t.TempDir())
	w := create(t, s)
	defer w.Abort()
	if _, err := w.Write([]byte("first half")); err != nil {
		t.Fatal(err)
	}

	// Only the write fails: the real file is put back, so Commit could publish it if it forgot.
	good := w.file
	readOnly, err := os.Open(good.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	w.file = readOnly
	if _, err := w.Write([]byte("second half")); err == nil {
		t.Fatal("Write to a read-only file succeeded")
	}
	w.file = good

	if _, err := w.Commit(); err == nil {
		t.Error("Commit after a failed Write succeeded")
	}
	checkCounts(t, s, 0, 0)
}

func TestFailedCommitRemovesTempFile(t *testing.T) {
	s := open(t, t.TempDir())
	w := create(t, s)
	if _, err := w.Write([]byte("never synced")); err != nil {
		t.Fatal(err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := w.Commit(); err == nil {
		t.Error("Commit of a closed file succeeded")
	}
	checkCounts(t, s, 0, 0)
}

func TestCrashDuringWrite(t *testing.T) {
	content := bytes.Repeat([]byte("row\n"), 10_000)
	half := content[:len(content)/2]
	if dir := os.Getenv(crashDirEnv); dir != "" {
		w := create(t, open(t, dir))
		if _, err := w.Write(half); err != nil {
			t.Fatal(err)
		}
		fmt.Println("ready")
		// Blocks until the parent kills this process, and ends if the parent dies first.
		io.Copy(io.Discard, os.Stdin)
		return
	}

	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestCrashDuringWrite$")
	child.Env = append(os.Environ(), crashDirEnv+"="+dir)
	if _, err := child.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(stdout).ReadString('\n')
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	// Wait reports the kill as an error.
	child.Wait()
	if line != "ready\n" {
		t.Fatalf("child said %q, %v", line, readErr)
	}

	s := open(t, dir)
	// The leftover shows the child died mid-write, and that Open left it alone.
	checkCounts(t, s, 0, 1)
	if _, err := s.Path(hashOf(half)); !errors.Is(err, ErrNotFound) {
		t.Errorf("Path of the partial content = %v, want ErrNotFound", err)
	}
	if _, err := put(s, content); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, content)
	checkCounts(t, s, 1, 1)
}
