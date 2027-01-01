// What must outlast this process goes in a store: the sign-ins, and who does what when there is more than one process.

package server

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync"
	"time"
)

// Store keeps what this server must still know after it slept or started again, and shares it with the other processes of the app. Make one
// for the database that you have. The values are encrypted before they come here, so it only has to keep bytes.
type Store interface {
	// Get is the value of a key, or nil when there is none or its time is over.
	Get(ctx context.Context, key string) ([]byte, error)
	// Put keeps a value until ends, in place of the one before.
	Put(ctx context.Context, key string, value []byte, ends time.Time) error
	// Delete takes a value away, and says whether there was one. Of two calls at the same time only one may hear that there was.
	Delete(ctx context.Context, key string) (bool, error)
	// Keys are the keys that begin with prefix. Only a server that is always on asks.
	Keys(ctx context.Context, prefix string) ([]string, error)
	// Claim gives a key to holder for as long as lasts says, and says whether it did. It does not when another holder has the key and their
	// time is not over. The one who has it may claim it again, for longer, and gives it back with a lasts of 0. It must do this in one step,
	// as an SQL "INSERT ... ON CONFLICT ... DO UPDATE ... WHERE" does. Claims and values are apart: a key can have both.
	Claim(ctx context.Context, key, holder string, lasts time.Duration) (bool, error)
}

// MemoryStore keeps everything in this process, and forgets it when the process ends. It is what a server uses that is given no store.
func MemoryStore() Store {
	return &memory{values: map[string]kept{}, claims: map[string]claimed{}}
}

type kept struct {
	value []byte
	ends  time.Time
}

type claimed struct {
	holder string
	ends   time.Time
}

type memory struct {
	lock   sync.Mutex
	values map[string]kept
	claims map[string]claimed
}

func (m *memory) Get(_ context.Context, key string) ([]byte, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	if one, found := m.values[key]; found && time.Now().Before(one.ends) {
		return one.value, nil
	}

	return nil, nil
}

func (m *memory) Put(_ context.Context, key string, value []byte, ends time.Time) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	for key, one := range m.values {
		if !time.Now().Before(one.ends) {
			delete(m.values, key)
		}
	}
	m.values[key] = kept{bytes.Clone(value), ends}

	return nil
}

func (m *memory) Delete(_ context.Context, key string) (bool, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	one, found := m.values[key]
	delete(m.values, key)

	return found && time.Now().Before(one.ends), nil
}

func (m *memory) Keys(_ context.Context, prefix string) ([]string, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	var keys []string
	for key, one := range m.values {
		if strings.HasPrefix(key, prefix) && time.Now().Before(one.ends) {
			keys = append(keys, key)
		}
	}

	return keys, nil
}

func (m *memory) Claim(_ context.Context, key, holder string, lasts time.Duration) (bool, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	if one, found := m.claims[key]; found && one.holder != holder && time.Now().Before(one.ends) {
		return false, nil
	}
	if lasts <= 0 {
		delete(m.claims, key)
	} else {
		m.claims[key] = claimed{holder, time.Now().Add(lasts)}
	}

	return true, nil
}

const (
	shortestSecret = 32
	storeWait      = 10 * time.Second
)

// vault encrypts what goes into the store, with AES-256-GCM. The key of a value is sealed with it, so nobody who can write to the store can
// put the sign-in of one person in the place of another.
type vault struct {
	Store
	cipher cipher.AEAD
}

func newVault(store Store, secret string) (*vault, error) {
	if store == nil {
		store, secret = MemoryStore(), rand.Text()+rand.Text()
	}
	if len(secret) < shortestSecret {
		return nil, errors.New("server: a store needs a Secret of 32 characters or more, such as what `openssl rand -hex 32` prints")
	}
	key, err := hkdf.Key(sha256.New, []byte(secret), nil, "traderspost server store", 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	sealing, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}

	return &vault{store, sealing}, nil
}

func (v *vault) save(ctx context.Context, key string, value any, ends time.Time) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	// When it ends is sealed too, for a store that gives a value for too long.
	plain := append(binary.BigEndian.AppendUint64(nil, uint64(ends.Unix())), raw...)
	ctx, stop := context.WithTimeout(ctx, storeWait)
	defer stop()

	return v.Put(ctx, key, v.cipher.Seal(nil, nil, plain, []byte(key)), ends)
}

// load says whether there was a value. One that was sealed with another secret counts as none, so that people sign in again.
func (v *vault) load(ctx context.Context, key string, into any) (bool, error) {
	ctx, stop := context.WithTimeout(ctx, storeWait)
	defer stop()
	sealed, err := v.Get(ctx, key)
	if err != nil || len(sealed) == 0 {
		return false, err
	}
	plain, err := v.cipher.Open(nil, nil, sealed, []byte(key))
	if err != nil || len(plain) < 8 {
		log.Print("Something in the store was saved with another secret, and is left out.")

		return false, nil
	}
	if time.Now().Unix() >= int64(binary.BigEndian.Uint64(plain)) {
		return false, nil
	}

	return true, json.Unmarshal(plain[8:], into)
}

// take loads a value that works once.
func (v *vault) take(ctx context.Context, key string, into any) (bool, error) {
	found, err := v.load(ctx, key, into)
	if err != nil || !found {
		return false, err
	}

	return v.Delete(ctx, key)
}

// hold waits until this process has the key for itself. Call what it returns to give it back.
func (v *vault) hold(ctx context.Context, key string, lasts time.Duration) (func(), error) {
	holder := rand.Text()
	for {
		mine, err := v.Claim(ctx, key, holder, lasts)
		if err != nil {
			return nil, err
		}
		if mine {
			return func() { v.giveBack(key, holder) }, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (v *vault) giveBack(key, holder string) {
	ctx, stop := context.WithTimeout(context.Background(), storeWait)
	defer stop()
	if _, err := v.Claim(ctx, key, holder, 0); err != nil {
		log.Printf("A claim was not given back, and runs out by itself: %v", err)
	}
}
