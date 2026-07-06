package lock

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	id  string
	key string
	ck  kvtest.IKVClerk
	// You may add code here
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, key: lockname, id: kvtest.RandValue(8)}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	for {
		value, version, _ := lk.ck.Get(lk.key)
		if value == lk.id {
			return
		}
		if value == "" {
			ok := lk.ck.Put(lk.key, lk.id, version)
			if ok == rpc.OK {
				return
			}
		}

	}
	// Your code here
}

func (lk *Lock) Release() {
	_, version, _ := lk.ck.Get(lk.key)
	lk.ck.Put(lk.key, "", version)
}
