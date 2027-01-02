package ingest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/John41x/Forkline/internal/catalog"
)

var (
	// ErrUploadTooLarge reports a body over Config.MaxUploadBytes.
	ErrUploadTooLarge = errors.New("upload is too large")
	// ErrRecordTooLong reports a line over Config.MaxRecordBytes.
	ErrRecordTooLong = errors.New("record is too long")
	// ErrNoRecords reports a body with nothing but blank lines.
	ErrNoRecords = errors.New("upload holds no records")
)

// StartUpload starts a load of the newline-delimited records in body, like Start. The whole
// body is put in a temp file first, so that a slow sender holds no load slot, and one that
// breaks off leaves nothing behind. Besides the errors of Start there are ErrUploadTooLarge,
// ErrRecordTooLong, ErrNoRecords and whatever reading body returns.
func (l *Loader) StartUpload(ctx context.Context, product, branch string, body io.Reader) (catalog.Load, error) {
	// Checked before the body is read, so that nothing is sent in vain.
	if _, _, err := l.target(ctx, product, branch); err != nil {
		return catalog.Load{}, err
	}
	cfg := l.cfg.withDefaults()
	src, records, err := spool(cfg.SpoolDir, body, cfg.MaxUploadBytes, cfg.MaxRecordBytes)
	if err != nil {
		return catalog.Load{}, err
	}
	return l.startOwned(ctx, product, branch, fmt.Sprintf("upload: %d records", records), src)
}

// startOwned is Start for a source that nobody else will close if the load is refused.
func (l *Loader) startOwned(ctx context.Context, product, branch, message string, src Source) (catalog.Load, error) {
	load, err := l.Start(ctx, product, branch, message, src)
	if err != nil {
		closeSource(src)
	}
	return load, err
}

// closeSource closes a source that holds something open.
func closeSource(src Source) {
	// A source is only read, so a failed close loses nothing.
	if c, ok := src.(io.Closer); ok {
		c.Close()
	}
}

// upload is the records of one spooled body, one to a line.
type upload struct {
	file  *os.File
	lines *bufio.Reader
}

// Next returns the next record, or io.EOF after the last one.
func (u *upload) Next(context.Context) ([]byte, error) {
	// ReadBytes returns a copy, and spool ended every record with a newline.
	line, err := u.lines.ReadBytes('\n')
	if errors.Is(err, io.EOF) && len(line) == 0 {
		return nil, io.EOF
	}
	if err != nil {
		return nil, fmt.Errorf("read spooled upload: %w", err)
	}
	return line[:len(line)-1], nil
}

// Close frees the file.
func (u *upload) Close() error { return u.file.Close() }

// spool copies the records of body to a temp file and counts them.
func spool(dir string, body io.Reader, maxBytes int64, maxRecord int) (*upload, int64, error) {
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, 0, fmt.Errorf("create spool directory: %w", err)
		}
	}
	file, err := os.CreateTemp(dir, "upload-*")
	if err != nil {
		return nil, 0, fmt.Errorf("create spool file: %w", err)
	}
	// Without a name the file is gone once it is closed, also after a crash.
	if err := os.Remove(file.Name()); err != nil {
		file.Close()
		return nil, 0, fmt.Errorf("unlink spool file: %w", err)
	}
	records, err := copyRecords(file, body, maxBytes, maxRecord)
	if err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	return &upload{file: file, lines: bufio.NewReader(file)}, records, nil
}

// copyRecords writes the lines of body that are not blank to w, each ended by a newline.
// They need not be valid JSON, as those that are not belong in the quarantine.
func copyRecords(w io.Writer, body io.Reader, maxBytes int64, maxRecord int) (int64, error) {
	// One byte more than allowed shows that there was more.
	limited := &io.LimitedReader{R: body, N: maxBytes + 1}
	lines := bufio.NewScanner(limited)
	// Room for the longest record with its \r\n.
	lines.Buffer(make([]byte, 0, min(64<<10, maxRecord+2)), maxRecord+2)
	out := bufio.NewWriter(w)
	tooLong := func(line int64) error {
		return fmt.Errorf("line %d: %w: at most %d bytes", line, ErrRecordTooLong, maxRecord)
	}

	var line, records int64
	for lines.Scan() {
		line++
		record := lines.Bytes()
		// Only what JSON counts as white space.
		if len(bytes.Trim(record, " \t\r\n")) == 0 {
			continue
		}
		if len(record) > maxRecord {
			return 0, tooLong(line)
		}
		// A failed write is reported by Flush.
		out.Write(record)
		out.WriteByte('\n')
		records++
	}
	// The scanner hands out what it has of a line before it reports that reading failed,
	// so nothing counts until this has been asked.
	if err := lines.Err(); errors.Is(err, bufio.ErrTooLong) {
		return 0, tooLong(line + 1)
	} else if err != nil {
		return 0, fmt.Errorf("read upload: %w", err)
	}
	if limited.N == 0 {
		return 0, fmt.Errorf("%w: at most %d bytes", ErrUploadTooLarge, maxBytes)
	}
	if records == 0 {
		return 0, ErrNoRecords
	}
	if err := out.Flush(); err != nil {
		return 0, fmt.Errorf("write spool file: %w", err)
	}
	return records, nil
}
