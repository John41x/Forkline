// Package store keeps immutable files on local disk, named by the SHA-256 of their bytes.
package store

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ErrNotFound reports that no object has the hash.
var ErrNotFound = errors.New("not found")

var errFinished = errors.New("writer already committed or aborted")

// Object is one stored file.
type Object struct {
	Hash      string
	SizeBytes int64
}

// Store is a directory of objects, safe for many goroutines and processes.
type Store struct {
	objects string
	tmp     string
}

// Writer builds one object and is meant for a single goroutine.
type Writer struct {
	objects string
	file    *os.File
	hash    hash.Hash
	size    int64
	failed  error
	done    bool
}

// Open prepares a store in dir. Leftover temp files stay, as another process may still be writing them.
func Open(dir string) (*Store, error) {
	dir = filepath.Clean(dir)
	s := &Store{objects: filepath.Join(dir, "objects"), tmp: filepath.Join(dir, "tmp")}
	for _, path := range []string{s.objects, s.tmp} {
		if err := makeDir(path); err != nil {
			return nil, fmt.Errorf("open store: %w", err)
		}
	}
	return s, nil
}

// Create starts a new object in a temp file.
func (s *Store) Create() (*Writer, error) {
	// The temp directory shares a file system with the objects, so the final rename is atomic.
	file, err := os.CreateTemp(s.tmp, "object-*")
	if err != nil {
		return nil, fmt.Errorf("create temp file: %w", err)
	}
	return &Writer{objects: s.objects, file: file, hash: sha256.New()}, nil
}

// Write appends p to the object without keeping it in memory.
func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.file.Write(p)
	// A short write stores only part of p, and the name must match what is stored.
	w.hash.Write(p[:n])
	w.size += int64(n)
	if err != nil {
		w.failed = fmt.Errorf("write object: %w", err)
		return n, w.failed
	}
	return n, nil
}

// Commit publishes the object and returns only once it would survive a power cut.
func (w *Writer) Commit() (Object, error) {
	if w.done {
		return Object{}, errFinished
	}
	w.done = true

	object := Object{Hash: hex.EncodeToString(w.hash.Sum(nil)), SizeBytes: w.size}
	if err := w.publish(object.Hash); err != nil {
		// Closing and removing are cleanup only, and the first error is the one worth reporting.
		w.file.Close()
		os.Remove(w.file.Name())
		return Object{}, fmt.Errorf("commit object: %w", err)
	}
	return object, nil
}

// Abort discards the object. It does nothing once the writer is finished, so it is safe to defer.
func (w *Writer) Abort() error {
	if w.done {
		return nil
	}
	w.done = true

	// The bytes are being thrown away, so a failed close loses nothing.
	w.file.Close()
	if err := os.Remove(w.file.Name()); err != nil {
		return fmt.Errorf("abort object: %w", err)
	}
	return nil
}

// Path returns where the object with this hash is stored.
func (s *Store) Path(hash string) (string, error) {
	// Anything but a hash could name a file outside the objects directory.
	if !validHash(hash) {
		return "", fmt.Errorf("object %q: %w", hash, ErrNotFound)
	}
	path := filepath.Join(s.objects, hash)
	_, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("object %s: %w", hash, ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("stat object: %w", err)
	}
	return path, nil
}

// publish moves the temp file to its final name, syncing the bytes first so the name never points at less.
func (w *Writer) publish(name string) error {
	if w.failed != nil {
		return w.failed
	}
	if err := w.file.Chmod(0o444); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	// Replacing an existing object is harmless to its readers and repairs a damaged copy.
	if err := os.Rename(w.file.Name(), filepath.Join(w.objects, name)); err != nil {
		return err
	}
	return syncDir(w.objects)
}

// validHash reports whether s is a SHA-256 in lowercase hex.
func validHash(s string) bool {
	return len(s) == hex.EncodedLen(sha256.Size) && strings.Trim(s, "0123456789abcdef") == ""
}

// makeDir creates path and any missing parents so that they survive a power cut.
func makeDir(path string) error {
	parent := filepath.Dir(path)
	if _, err := os.Stat(parent); errors.Is(err, fs.ErrNotExist) {
		if err := makeDir(parent); err != nil {
			return err
		}
	}
	err := os.Mkdir(path, 0o755)
	if errors.Is(err, fs.ErrExist) {
		info, statErr := os.Stat(path)
		if statErr != nil {
			return statErr
		}
		if info.IsDir() {
			err = nil
		}
	}
	if err != nil {
		return err
	}
	// Synced even if the directory was there, as whoever made it may not have got this far.
	return syncDir(parent)
}

// syncDir makes the names in a directory durable.
func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
