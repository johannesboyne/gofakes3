package s3bolt

import (
	"bytes"
	"crypto/md5"
	"fmt"
	"io"
	"runtime/debug"
	"strings"
	"testing"
)

// An object that GetObject or HeadObject returned is used after its
// transaction has ended: that is when the server reads the contents and the
// ETag. Bolt maps the database file into memory, and maps it again when the
// file grows, so nothing of an object may point into the mapping.
func TestObjectOutlivesTransaction(t *testing.T) {
	// Let a read of unmapped memory fail this test, not end the test binary.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("the object points into the mapping of the database file: %v", r)
		}
	}()

	db, _ := taggingTestBackend(t)
	body := strings.Repeat("contents ", 1000)
	hash := md5.Sum([]byte(body))
	putObject(t, db, "k", body, nil)

	obj, err := db.GetObject("b", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	head, err := db.HeadObject("b", "k")
	if err != nil {
		t.Fatal(err)
	}

	// Grow the database well past the size it is mapped with, and replace the
	// object so that its page is free to be used again.
	filler := strings.Repeat("x", 1<<16)
	for i := 0; i < 64; i++ {
		putObject(t, db, fmt.Sprintf("fill-%d", i), filler, nil)
	}
	putObject(t, db, "k", filler, nil)

	got, err := io.ReadAll(obj.Contents)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != body {
		t.Fatal("the contents of the object changed after it was returned")
	}
	if !bytes.Equal(obj.Hash, hash[:]) || !bytes.Equal(head.Hash, hash[:]) {
		t.Fatalf("the hash of the object changed after it was returned: %x and %x, want %x", obj.Hash, head.Hash, hash)
	}
}
