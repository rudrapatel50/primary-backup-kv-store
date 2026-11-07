/*
Your test file.  Nothing here is graded.  Write your own tests as you
go.  Delete or change the examples below.

Useful commands:

    go test .                      run every test in this folder
    go test -run TestSmoke .       run only tests whose name has TestSmoke
    go test -v .                   print each test name as it runs
    go test -race .                catch data races (needed for Part 2)

A good habit: when you find a bug, add a test that would have caught
it.  Then you never chase the same bug twice.
*/

package main

import (
	"fmt"
	"net"
	"net/rpc"
	"testing"
	"time"
)

/*
A smoke test.  Starts a single KVServer (no backup), writes a key,
reads it back, and checks the value.  Passes once Part 1 is done.
*/
func TestSmokeSingleServer(t *testing.T) {
	addr := "127.0.0.1:21001"

	kv := MakeKVServer(addr, "")
	defer kv.Kill()

	srv := rpc.NewServer()
	if err := srv.Register(kv); err != nil {
		t.Fatalf("register: %v", err)
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()
	go srv.Accept(lis)

	time.Sleep(100 * time.Millisecond)

	ck := MakeClerk(addr)
	ck.Put("hello", "world")
	if got := ck.Get("hello"); got != "world" {
		t.Fatalf("Get(hello) = %q, want %q", got, "world")
	}
}

//Template for Part 2.  Uncomment and fill in once ForwardOp works.

func TestSmokePrimaryBackup(t *testing.T) {
	backupAddr := "127.0.0.1:21011"
	primaryAddr := "127.0.0.1:21012"

	backup := MakeKVServer(backupAddr, "")
	// ... register, listen ...
	defer backup.Kill()
	srv1 := rpc.NewServer()
	srv1.Register(backup)

	lis1, err := net.Listen("tcp", backupAddr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis1.Close()
	go srv1.Accept(lis1)

	primary := MakeKVServer(primaryAddr, backupAddr)
	// ... register, listen ...
	defer primary.Kill()
	srv2 := rpc.NewServer()
	srv2.Register(primary)

	lis2, err := net.Listen("tcp", primaryAddr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis2.Close()

	go srv2.Accept(lis2)

	time.Sleep(100 * time.Millisecond)

	ck := MakeClerk(primaryAddr)

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("k%d", i)
		val := fmt.Sprintf("v%d", i)
		ck.Put(key, val)
	}

	if got := ck.Get("k99"); got != "v99" {
		t.Fatalf("Get(k99) = %q, want %q", got, "v99")
	}

	primary.mu.Lock()
	backup.mu.Lock()
	defer primary.mu.Unlock()
	defer backup.mu.Unlock()
	if len(primary.store) != len(backup.store) {
		t.Fatalf("store sizes differ: primary=%d backup=%d",
			len(primary.store), len(backup.store))
	}
	for k, v := range primary.store {
		if got := backup.store[k]; got != v {
			t.Fatalf("key %q: primary=%q backup=%q", k, v, got)
		}
	}
}
