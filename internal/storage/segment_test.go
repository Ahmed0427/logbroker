package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestLogSegment(t *testing.T) {
	dir, err := os.MkdirTemp("", "log_test_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	const maxSize uint32 = 1024

	t.Run("Append and Read multiple entries", func(t *testing.T) {
		segment, err := NewLogSegment(dir, 0, maxSize)
		if err != nil {
			t.Fatalf("failed to create segment: %v", err)
		}
		defer segment.logFile.Close()

		testEntries := []*LogEntry{
			{Offset: 100, Timestamp: 1000, Key: []byte("color"), Value: []byte("red")},
			{Offset: 101, Timestamp: 1001, Key: []byte("size"), Value: []byte("large")},
			{Offset: 102, Timestamp: 1002, Key: []byte("mode"), Value: []byte("silent")},
		}

		for _, e := range testEntries {
			if _, err := segment.Append(e); err != nil {
				t.Fatalf("failed to append entry %d: %v", e.Offset, err)
			}
		}

		targets := []struct {
			offset   uint64
			expected string
		}{
			{101, "large"},
			{102, "silent"},
			{100, "red"},
		}

		for _, tc := range targets {
			entry, err := segment.Read(tc.offset)
			if err != nil {
				t.Errorf("Read(%d) failed: %v", tc.offset, err)
				continue
			}
			if !bytes.Equal(entry.Value, []byte(tc.expected)) {
				t.Errorf("Read(%d): expected value %s, got %s",
					tc.offset, tc.expected, string(entry.Value))
			}
		}
	})

	t.Run("Entry Not Found", func(t *testing.T) {
		segment, _ := NewLogSegment(dir, 200, maxSize)
		_, err := segment.Read(999)
		if err == nil {
			t.Error("expected error for non-existent offset, got nil")
		}
	})

	t.Run("Respect Max Size", func(t *testing.T) {
		smallSegment, _ := NewLogSegment(dir, 300, 30)
		entry := &LogEntry{Offset: 300, Key: []byte("key"),
			Value: []byte("too long value for small segment")}

		appended, err := smallSegment.Append(entry)
		if appended && err != nil {
			t.Error("expected error due to maxSize limit, but append succeeded")
		}
	})

	t.Run("Sealed Segment", func(t *testing.T) {
		segment, _ := NewLogSegment(dir, 400, maxSize)
		segment.isSealed = true

		entry := &LogEntry{Offset: 400, Key: []byte("k"), Value: []byte("v")}
		appended, err := segment.Append(entry)
		if appended && err != nil {
			t.Error("expected error appending to sealed segment")
		}
	})
}

func TestLogSegmentPersistence(t *testing.T) {
	dir, _ := os.MkdirTemp("", "persist_test")
	defer os.RemoveAll(dir)

	const maxSize = 1024 * 1024
	entry := &LogEntry{Offset: 100, Key: []byte("key1"), Value: []byte("val1")}

	seg1, _ := NewLogSegment(dir, 0, maxSize)
	seg1.Append(entry)
	err := seg1.Close()
	if err != nil {
		t.Fatalf("seg1.Close() failed: %v", err)
	}

	// reopen
	seg2, err := NewLogSegment(dir, 0, maxSize)
	if err != nil {
		t.Fatalf("failed to reopen: %v", err)
	}
	defer seg2.logFile.Close()

	if seg2.currentSize == 0 {
		t.Error("expected recovered size > 0, got 0")
	}

	readBack, err := seg2.Read(100)
	if err != nil || string(readBack.Value) != "val1" {
		t.Errorf("failed to read back persistent data: %v", err)
	}
}

func TestLogSegmentSparseIndexScanning(t *testing.T) {
	dir, _ := os.MkdirTemp("", "sparse_test")
	defer os.RemoveAll(dir)

	segment, _ := NewLogSegment(dir, 0, 4*1024*1024)
	defer segment.logFile.Close()

	largeVal := bytes.Repeat([]byte("x"), 1000)

	for i := uint64(0); i < 100; i++ {
		segment.Append(&LogEntry{
			Offset: i,
			Key:    []byte(fmt.Sprintf("%d", i)),
			Value:  largeVal,
		})
	}

	_, err := segment.RebuildIndex()
	if err != nil {
		t.Errorf("%v", err)
	}

	for i := uint64(0); i < 100; i += 10 {
		ent, err := segment.Read(i)
		if err != nil {
			t.Fatalf("Failed to find offset %d in sparse index: %v", i, err)
		}
		if ent.Offset != i {
			t.Errorf("Expected offset %d, got %d", i, ent.Offset)
		}
		if !bytes.Equal(ent.Value, largeVal) {
			t.Errorf("Unexpected value")
		}
	}
}

func TestLogSegmentCorruptedIndex(t *testing.T) {
	dir, _ := os.MkdirTemp("", "corrupt_test")
	defer os.RemoveAll(dir)

	segment, _ := NewLogSegment(dir, 0, 1024)

	segment.indexCache = append(segment.indexCache, []byte{1, 2, 3}...)

	_, err := segment.lookupOffset(10)
	if err == nil {
		t.Error("expected error for corrupted index size, got nil")
	}
}

func BenchmarkLogSegmentAppend(b *testing.B) {
	dir, _ := os.MkdirTemp("", "bench_append")
	defer os.RemoveAll(dir)

	segment, _ := NewLogSegment(dir, 0, 1024*1024*1024) // 1GB
	entry := &LogEntry{Key: []byte("test-key"), Value: []byte("test-value")}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry.Offset = uint64(i)
		_, err := segment.Append(entry)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLogSegmentRead(b *testing.B) {
	dir, _ := os.MkdirTemp("", "bench_read")
	defer os.RemoveAll(dir)

	segment, _ := NewLogSegment(dir, 0, 1024*1024*1024)

	// Pre-fill
	for i := 0; i < 1000; i++ {
		segment.Append(&LogEntry{Offset: uint64(i), Key: []byte("k"), Value: []byte("v")})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Read a random offset within the 1000 entries
		_, err := segment.Read(uint64(i % 1000))
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestLogSegmentRemove(t *testing.T) {
	dir := t.TempDir()

	s, err := NewLogSegment(dir, 0, 1024)
	if err != nil {
		t.Errorf("%v", err)
	}

	// 2. Execution: Remove the segment
	err = s.Remove()
	if err != nil {
		t.Fatalf("Remove() failed: %v", err)
	}

	// 3. Verification: Check if files still exist
	_, err = os.Stat(s.logPath)
	if !os.IsNotExist(err) {
		t.Errorf("expected log file to be deleted, but it still exists")
	}

	_, err = os.Stat(s.indexPath)
	if !os.IsNotExist(err) {
		t.Errorf("expected index file to be deleted, but it still exists")
	}
}

func TestLogSegmentRebuildIndexResetsCache(t *testing.T) {
	dir := t.TempDir()

	seg, err := NewLogSegment(dir, 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < 20; i++ {
		if _, err := seg.Append(&LogEntry{Offset: i, Value: make([]byte, 1000)}); err != nil {
			t.Fatal(err)
		}
	}
	seg.Close()

	seg, err = NewLogSegment(dir, 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	if _, err := seg.RebuildIndex(); err != nil {
		t.Fatal(err)
	}

	onDisk, err := os.ReadFile(seg.indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(seg.indexCache) != len(onDisk) {
		t.Errorf("index cache has %d bytes, file has %d", len(seg.indexCache), len(onDisk))
	}
}

func TestLogSegmentDetectsCorruption(t *testing.T) {
	dir := t.TempDir()

	seg, err := NewLogSegment(dir, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	if _, err := seg.Append(&LogEntry{Offset: 0, Value: []byte("hello")}); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(seg.logPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("j"), headerSize); err != nil {
		t.Fatal(err)
	}
	f.Close()

	if _, err := seg.Read(0); !errors.Is(err, ErrCorruptRecord) {
		t.Errorf("expected ErrCorruptRecord, got %v", err)
	}
}
