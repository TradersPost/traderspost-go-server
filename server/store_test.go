package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

const secret = "0123456789abcdef0123456789abcdef"

func newFake() *fakeTradersPost {
	return &fakeTradersPost{refreshTokens: map[string]bool{}, lasts: 3600}
}

func TestASignInIsStillThereAfterARestart(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	token := process(t, fake, store, secret).signIn()
	again := process(t, fake, store, secret)
	again.status(200, "GET", "/v1/account", token)
	again.signIn()
	equal(t, len(fake.to("/oauth/register")), 1)
	// With another secret nobody is signed in, and people can sign in again.
	other := process(t, fake, store, strings.Repeat("x", 32))
	other.status(401, "GET", "/v1/account", token)
	other.status(200, "GET", "/v1/account", other.signIn())
}

func TestASignInCanBeginInOneProcessAndEndInAnother(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	one, two := process(t, fake, store, secret), process(t, fake, store, secret)
	state := query(one, one.ask(clientAddress, "read:account")).Get("state")
	back := two.call("GET", "/oauth/back?"+url.Values{"state": {state}, "iss": {"https://api.test"}, "code": {"tp-code"}}.Encode(), "", "")
	code := query(two, back).Get("code")
	equal(t, one.take(code, verifier).Code, 200)
	equal(t, two.take(code, verifier).Code, 400)
}

func TestProcessesShareOneRenewal(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	fake.lasts = 30
	one, two := process(t, fake, store, secret), process(t, fake, store, secret)
	token := one.signIn()
	fake.lasts = 3600
	var together sync.WaitGroup
	for range 3 {
		together.Go(func() { one.status(200, "GET", "/v1/account", token) })
		together.Go(func() { two.status(200, "GET", "/v1/account", token) })
	}
	together.Wait()
	equal(t, len(fake.to("/oauth/token")), 2)
}

func TestSigningOutInOneProcessCountsInTheOther(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	one, two := process(t, fake, store, secret), process(t, fake, store, secret)
	token := one.signIn()
	two.status(200, "GET", "/v1/account", token)
	one.call("POST", "/oauth/revoke", "", url.Values{"token": {token}}.Encode())
	who, err := two.server.(*Server).gate.find(t.Context(), hash(token), true)
	if who != nil || err != nil {
		t.Errorf("It is still there: %v", err)
	}
	two.status(401, "GET", "/v1/account", token)
}

// broken is a store that does not answer.
type broken struct{ Store }

func (broken) Get(context.Context, string) ([]byte, error) { return nil, errors.New("gone") }

func TestNobodyIsSignedOutWhenTheStoreFails(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	token := process(t, fake, store, secret).signIn()
	process(t, fake, broken{store}, secret).status(503, "GET", "/v1/account", token)
	process(t, fake, store, secret).status(200, "GET", "/v1/account", token)
}

func TestTheStoreNeverGetsATokenThatCanBeRead(t *testing.T) {
	fake, store := newFake(), MemoryStore()
	c := process(t, fake, store, secret)
	token := c.signIn()
	c.status(200, "GET", "/hello", token)
	values := store.(*memory).values
	equal(t, len(values) >= 3, true)
	for key, one := range values {
		for _, secret := range []string{token, "access-", "refresh-", "Test account"} {
			if bytes.Contains(one.value, []byte(secret)) || strings.Contains(key, secret) {
				t.Errorf("%q can be read in %s", secret, key)
			}
		}
	}
}

func TestAValueOnlyOpensAtItsOwnKeyAndInItsTime(t *testing.T) {
	store := MemoryStore()
	v, err := newVault(store, secret)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	load := func(key string) bool {
		found, err := v.load(t.Context(), key, &got)
		if err != nil {
			t.Fatal(err)
		}

		return found
	}
	_ = v.save(t.Context(), "session/one", "mine", time.Now().Add(time.Hour))
	equal(t, load("session/one") && got == "mine", true)
	sealed, _ := store.Get(t.Context(), "session/one")
	_ = store.Put(t.Context(), "session/two", sealed, time.Now().Add(time.Hour))
	equal(t, load("session/two"), false)
	// Also when the store gives it for too long.
	_ = v.save(t.Context(), "session/old", "mine", time.Now().Add(-time.Second))
	old := store.(*memory).values["session/old"]
	_ = store.Put(t.Context(), "session/old", old.value, time.Now().Add(time.Hour))
	equal(t, load("session/old"), false)
}

func TestAStoreNeedsALongSecret(t *testing.T) {
	if _, err := New(t.Context(), Config{Store: MemoryStore(), Secret: "short"}); err == nil {
		t.Error("A short secret was taken.")
	}
}

func TestTheServerSleepsWhenNoClientIsConnected(t *testing.T) {
	heard := make(chan traderspost.StreamMessage, 10)
	c, fake := startLive(t, func(with *Config) {
		yourCode(heard)(with)
		with.AlwaysOn = false
	})
	relay := c.server.(*Server).gate.relay
	relay.linger = 20 * time.Millisecond
	token := c.signIn()
	c.status(200, "GET", "/v1/account", token)
	time.Sleep(50 * time.Millisecond)
	equal(t, fake.connections("market")+fake.connections("trading"), 0)

	for round := 1; round <= 2; round++ {
		// A client wakes it, with your own code, and nobody signs in again.
		one := c.phone(token, "market")
		up := fake.socket("trading", round)
		up.say(order(up.next(t, "subscribe")["given"]))
		equal(t, (<-heard).StreamType(), "order")
		_ = one.CloseNow()
		for _, endpoint := range []string{"market", "trading"} {
			fake.socket(endpoint, round).over(t)
		}
		relay.working.Wait()
	}
	equal(t, len(fake.to("/oauth/token")), 1)
}

func TestAServerThatIsAlwaysOnGoesOnAfterARestart(t *testing.T) {
	heard := make(chan traderspost.StreamMessage, 10)
	store := MemoryStore()
	shared := func(with *Config) {
		yourCode(heard)(with)
		with.Store, with.Secret = store, secret
	}
	_, fake := startLive(t, nil)
	one, stop := fake.process(shared)
	one.signIn()
	fake.socket("trading", 1)
	// The second process waits while the first one runs the code, and takes over when that one ends.
	fake.process(shared)
	time.Sleep(50 * time.Millisecond)
	equal(t, fake.connections("trading"), 1)
	stop()
	fake.process(shared)
	up := fake.socket("trading", 2)
	up.say(order(up.next(t, "subscribe")["given"]))
	equal(t, (<-heard).StreamType(), "order")
	time.Sleep(50 * time.Millisecond)
	equal(t, fake.connections("trading"), 2)
	raw, _ := json.Marshal(len(fake.to("/v1/account")))
	equal(t, string(raw), "1")
}

func TestAnotherProcessWaitsForCodeThatIsSlowToStop(t *testing.T) {
	store := MemoryStore()
	_, fake := startLive(t, nil)
	started, goOn := make(chan string, 2), make(chan struct{})
	process := func(name string) (client, func()) {
		return fake.process(func(with *Config) {
			yourCode(nil)(with)
			with.Store, with.Secret = store, secret
			with.claimLasts, with.claimEvery = 100*time.Millisecond, 20*time.Millisecond
			with.Start = func(*Person) {
				started <- name
				if name == "one" {
					<-goOn
				}
			}
		})
	}
	one, stop := process("one")
	one.signIn()
	equal(t, <-started, "one")
	process("two") // which finds the person in the store
	go stop()
	select {
	case <-started:
		close(goOn)
		t.Fatal("Both run at the same time.")
	case <-time.After(400 * time.Millisecond):
	}
	close(goOn)
	equal(t, <-started, "two")
}

func TestAClientCanUseAnyProcess(t *testing.T) {
	store := MemoryStore()
	_, fake := startLive(t, nil)
	shared := func(with *Config) { with.Store, with.Secret = store, secret }
	one, _ := fake.process(shared)
	two, _ := fake.process(shared)
	token := one.signIn()
	ticket := one.open(token)["market"]
	ticket["url"] = two.open(token)["market"]["url"] // the connection goes to the other one
	socket, _, err := dial(ticket)
	if err != nil {
		t.Fatal(err)
	}
	p := &phone{two, token, socket}
	equal(t, p.next()["type"], any("hello"))
	p.subscribe(frame{"channels": []string{"quotes"}, "symbols": []string{"AAPL"}})
	equal(t, fake.connections("market"), 1)
}
