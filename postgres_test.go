package main

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TradersPost/traderspost-go-server/server"
)

// stores are the one in memory and, with TEST_DATABASE_URL, the one in PostgreSQL. Add yours: all must do the same.
func stores(t *testing.T) map[string]server.Store {
	all := map[string]server.Store{"memory": server.MemoryStore()}
	address := os.Getenv("TEST_DATABASE_URL")
	if address == "" {
		t.Log("PostgreSQL is not tested: TEST_DATABASE_URL is not set.")

		return all
	}
	var opening sync.WaitGroup
	for range 5 { // processes that start at the same time
		opening.Go(func() {
			one, err := openPostgres(t.Context(), address)
			if err != nil {
				t.Error(err)

				return
			}
			one.Close()
		})
	}
	opening.Wait()
	one, err := openPostgres(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(one.Close)
	all["postgres"] = one

	return all
}

func TestAStoreKeepsWhatItShould(t *testing.T) {
	for name, store := range stores(t) {
		t.Run(name, func(t *testing.T) {
			ctx, key := t.Context(), fmt.Sprintf("test/%d/", time.Now().UnixNano())
			is := func(key, want string) {
				t.Helper()
				if got, err := store.Get(ctx, key); string(got) != want || err != nil {
					t.Errorf("%s is %q and not %q: %v", key, got, want, err)
				}
			}
			put := func(key, value string, lasts time.Duration) {
				t.Helper()
				if err := store.Put(ctx, key, []byte(value), time.Now().Add(lasts)); err != nil {
					t.Error(err)
				}
			}
			is(key+"a", "")
			put(key+"a", "one", time.Hour)
			put(key+"a", "two", time.Hour)
			put(key+"old", "gone", -time.Second)
			is(key+"a", "two")
			is(key+"old", "")
			if keys, err := store.Keys(ctx, key); fmt.Sprint(keys) != "["+key+"a]" || err != nil {
				t.Errorf("The keys are %v: %v", keys, err)
			}
			// Of many at the same time one takes it, and one gets the claim.
			var all sync.WaitGroup
			var took, claimed atomic.Int32
			for i := range 20 {
				all.Go(func() {
					if was, err := store.Delete(ctx, key+"a"); err != nil {
						t.Error(err)
					} else if was {
						took.Add(1)
					}
					if mine, err := store.Claim(ctx, key+"a", fmt.Sprint("holder ", i), time.Hour); err != nil {
						t.Error(err)
					} else if mine {
						claimed.Add(1)
					}
				})
			}
			all.Wait()
			if took.Load() != 1 || claimed.Load() != 1 {
				t.Errorf("%d took it and %d got the claim", took.Load(), claimed.Load())
			}
			is(key+"a", "") // a claim is not a value
		})
	}
}

func TestAClaimCanBeLongerGivenBackAndRunOut(t *testing.T) {
	for name, store := range stores(t) {
		t.Run(name, func(t *testing.T) {
			key := fmt.Sprint("test/", time.Now().UnixNano())
			for i, step := range []struct {
				holder string
				lasts  time.Duration
				want   bool
			}{
				{"one", time.Hour, true}, {"two", time.Hour, false}, {"two", 0, false}, {"one", time.Hour, true},
				{"one", 0, true}, {"two", 300 * time.Millisecond, true}, {"one", time.Hour, false},
			} {
				if got, err := store.Claim(t.Context(), key, step.holder, step.lasts); got != step.want || err != nil {
					t.Errorf("Step %d is %v: %v", i, got, err)
				}
			}
			time.Sleep(400 * time.Millisecond)
			if got, _ := store.Claim(t.Context(), key, "one", time.Hour); !got {
				t.Error("It did not run out.")
			}
		})
	}
}
