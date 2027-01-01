package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
	"github.com/coder/websocket"
)

// fakeStream is TradersPost with live data: it counts who connects and does what the test says.
type fakeStream struct {
	*fakeTradersPost
	test   *testing.T
	server *httptest.Server

	changes sync.Mutex
	sockets []*fakeSocket
	refused map[string]bool // tokens that TradersPost no longer takes
	orders  []string
}

type fakeSocket struct {
	*websocket.Conn
	endpoint, token string
	asked           chan frame
	ended           chan struct{}
	count           int
}

type frame map[string]any

func (f *fakeStream) RoundTrip(r *http.Request) (*http.Response, error) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	f.changes.Lock()
	no := f.refused[token]
	f.changes.Unlock()
	switch {
	case r.URL.Path == "/v1/streaming/sessions" && no:
		return answer(401, `{"status": 401, "code": "invalid_token", "detail": "Over."}`), nil
	case r.URL.Path == "/v1/streaming/sessions":
		at := func(name string) string {
			return fmt.Sprintf(`{"url": "%s/%s", "ticket": %q, "expires_at": "2099-01-01T00:00:00Z"}`, strings.Replace(f.server.URL, "http", "ws", 1), name, token)
		}

		return answer(201, fmt.Sprintf(`{"subprotocol": "traderspost.v1", "endpoints": {"market": %s, "trading": %s}, "accounts": [], "extra": 1,
			"limits": {"max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384}}`, at("market"), at("trading"))), nil
	case strings.HasSuffix(r.URL.Path, "/orders"):
		body, _ := io.ReadAll(r.Body)
		f.changes.Lock()
		f.orders = append(f.orders, string(body))
		f.changes.Unlock()

		return answer(201, `{"order": {"id": "o1"}}`), nil
	}

	return f.fakeTradersPost.RoundTrip(r)
}

func (f *fakeStream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	socket, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"traderspost.v1"}})
	if err != nil {
		return
	}
	one := &fakeSocket{socket, r.URL.Path[1:], strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), make(chan frame, 100), make(chan struct{}), 0}
	defer close(one.ended)
	one.say(frame{"type": "hello", "protocol": "traderspost.stream.v1", "session_id": "theirs", "expires_at": "2099-01-01T00:00:00Z", "accounts": []any{}, "sources": []any{}})
	f.changes.Lock()
	f.sockets = append(f.sockets, one)
	f.changes.Unlock()
	for {
		_, raw, err := socket.Read(context.Background())
		if err != nil {
			return
		}
		var asked frame
		_ = json.Unmarshal(raw, &asked)
		if asked["op"] == "subscribe" {
			one.count++
			id := fmt.Sprintf("theirs-%d", one.count)
			asked["given"] = id
			one.say(frame{"type": "subscribed", "id": asked["id"], "subscription_id": id, "channels": asked["channels"], "accounts": []any{}, "sources": []any{}})
		}
		one.asked <- asked
	}
}

func (s *fakeSocket) say(message frame) {
	raw, _ := json.Marshal(message)
	_ = s.Write(context.Background(), websocket.MessageText, raw)
}

func (s *fakeSocket) over(t *testing.T) {
	t.Helper()
	select {
	case <-s.ended:
	case <-time.After(5 * time.Second):
		t.Fatalf("The %s connection to TradersPost is still open.", s.endpoint)
	}
}

func (s *fakeSocket) next(t *testing.T, op string) frame {
	t.Helper()
	for {
		select {
		case asked := <-s.asked:
			if asked["op"] == op {
				return asked
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("The server did not send %q to TradersPost.", op)
		}
	}
}

// socket is the open connection of an endpoint that came as number n, from 1.
func (f *fakeStream) socket(endpoint string, n int) *fakeSocket {
	f.test.Helper()
	for range 500 {
		f.changes.Lock()
		all := slices.DeleteFunc(slices.Clone(f.sockets), func(one *fakeSocket) bool { return one.endpoint != endpoint })
		f.changes.Unlock()
		if len(all) >= n {
			return all[n-1]
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.test.Fatalf("There is no connection %d to %s.", n, endpoint)

	return nil
}

func (f *fakeStream) connections(endpoint string) int {
	f.changes.Lock()
	defer f.changes.Unlock()

	return len(slices.DeleteFunc(slices.Clone(f.sockets), func(one *fakeSocket) bool { return one.endpoint != endpoint }))
}

// phone is a device with the client of the app.
type phone struct {
	client
	token string
	*websocket.Conn
}

func startLive(t *testing.T, change func(*Config)) (client, *fakeStream) {
	fake := &fakeStream{fakeTradersPost: &fakeTradersPost{refreshTokens: map[string]bool{}, lasts: 3600}, test: t, refused: map[string]bool{}}
	fake.server = httptest.NewServer(fake)
	t.Cleanup(fake.server.Close)
	c, _ := fake.process(change)

	return c, fake
}

// process starts one process of the app. What it returns ends it, and waits until it is over.
func (f *fakeStream) process(change func(*Config)) (client, func()) {
	t, fake := f.test, f
	with := Config{API: "https://api.test", ClientAddresses: []string{clientAddress}, Allowed: allowed, Scopes: scopes, HTTPClient: &http.Client{Transport: fake}}
	var served atomic.Pointer[Server]
	here := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { served.Load().ServeHTTP(w, r) }))
	t.Cleanup(here.Close)
	with.Address = here.URL
	if change != nil {
		change(&with)
	}
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	s, err := New(ctx, with)
	if err != nil {
		t.Fatal(err)
	}
	served.Store(s)

	return client{t, s, fake.fakeTradersPost}, func() { stop(); s.Wait() }
}

func (c client) open(token string) map[string]map[string]string {
	c.Helper()
	got := c.call("POST", "/v1/streaming/sessions", token, "{}")
	equal(c, got.Code, 201)
	var session struct {
		Endpoints map[string]map[string]string `json:"endpoints"`
	}
	_ = json.Unmarshal(got.Body.Bytes(), &session)

	return session.Endpoints
}

func dial(endpoint map[string]string) (*websocket.Conn, *http.Response, error) {
	return websocket.Dial(context.Background(), endpoint["url"], &websocket.DialOptions{Subprotocols: []string{"traderspost.v1", "ticket." + endpoint["ticket"]}})
}

func (c client) phone(token, endpoint string) *phone {
	c.Helper()
	socket, _, err := dial(c.open(token)[endpoint])
	if err != nil {
		c.Fatal(err)
	}
	c.Cleanup(func() { _ = socket.CloseNow() })
	p := &phone{c, token, socket}
	equal(c, p.next()["type"], any("hello"))

	return p
}

func (p *phone) next() frame {
	p.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_, raw, err := p.Read(ctx)
	if err != nil {
		p.Fatalf("The device got no message: %v", err)
	}
	var got frame
	_ = json.Unmarshal(raw, &got)

	return got
}

func (p *phone) ask(command frame) {
	raw, _ := json.Marshal(command)
	_ = p.Write(context.Background(), websocket.MessageText, raw)
}

func (p *phone) subscribe(command frame) string {
	p.Helper()
	command["op"], command["id"] = "subscribe", "mine"
	p.ask(command)
	got := p.next()
	equal(p, got["type"], any("subscribed"))
	equal(p, got["id"], any("mine"))

	return got["subscription_id"].(string)
}

// closed reads until the end, and says with which code.
func (p *phone) closed() websocket.StatusCode {
	for {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := p.Read(ctx)
		stop()
		if err != nil {
			return websocket.CloseStatus(err)
		}
	}
}

func order(subscriptions ...any) frame {
	return frame{"type": "order", "subscriptions": subscriptions, "context": frame{"connection_account_id": "a", "mode": "paper"}, "channel": "orders", "event": "filled", "seq": 70, "data": frame{}}
}

func TestDevicesShareOneConnectionAndGetOnlyTheirOwn(t *testing.T) {
	c, fake := startLive(t, nil)
	one, two := c.phone(c.signIn(), "market"), c.phone(c.signIn(), "market")
	first := one.subscribe(frame{"channels": []string{"quotes"}, "symbols": []string{"AAPL"}})
	second := two.subscribe(frame{"channels": []string{"quotes"}, "symbols": []string{"MSFT"}})
	up := fake.socket("market", 1)
	aapl, msft := up.next(t, "subscribe"), up.next(t, "subscribe")
	up.say(frame{"type": "quote", "subscriptions": []any{msft["given"]}, "data": "msft"})
	up.say(frame{"type": "quote", "subscriptions": []any{aapl["given"]}, "data": "aapl"})
	up.say(frame{"type": "quote", "subscriptions": []any{aapl["given"], msft["given"]}, "data": "both"})
	for _, want := range []struct {
		p    *phone
		data string
		id   string
	}{{one, "aapl", first}, {one, "both", first}, {two, "msft", second}, {two, "both", second}} {
		got := want.p.next()
		equal(t, got["data"], any(want.data))
		equal(t, fmt.Sprint(got["subscriptions"]), "["+want.id+"]")
	}
	equal(t, fake.connections("market"), 1)
}

func TestADeviceGetsNumbersWithoutTheGapsOfOthers(t *testing.T) {
	c, fake := startLive(t, nil)
	one, two := c.phone(c.signIn(), "trading"), c.phone(c.signIn(), "trading")
	one.subscribe(frame{"channels": []string{"orders"}})
	two.subscribe(frame{"channels": []string{"orders"}})
	up := fake.socket("trading", 1)
	first, second := up.next(t, "subscribe")["given"], up.next(t, "subscribe")["given"]
	up.say(order(first))
	up.say(order(second))
	up.say(order(first))
	equal(t, one.next()["seq"], any(1.0))
	equal(t, one.next()["seq"], any(2.0))
	equal(t, two.next()["seq"], any(1.0))
}

func TestAResyncBringsASnapshotToThatDeviceAlone(t *testing.T) {
	c, fake := startLive(t, nil)
	one := c.phone(c.signIn(), "trading")
	id := one.subscribe(frame{"channels": []string{"orders"}})
	up := fake.socket("trading", 1)
	up.next(t, "subscribe")
	one.ask(frame{"op": "resync", "id": "r", "subscription_id": id})
	again := up.next(t, "subscribe")
	up.say(frame{"type": "snapshot", "subscriptions": []any{again["given"]}, "context": frame{"connection_account_id": "a"}, "channel": "orders", "reason": "subscribe", "seq": 9, "part": 1, "parts": 1, "data": frame{"orders": []any{}}})
	got := one.next()
	equal(t, got["reason"], any("client_requested"))
	equal(t, fmt.Sprint(got["subscriptions"]), "["+id+"]")
	one.ask(frame{"op": "resync", "id": "r2", "subscription_id": id})
	equal(t, one.next()["code"], any("rate_limited"))
}

func yourCode(heard chan<- traderspost.StreamMessage) func(*Config) {
	return func(with *Config) {
		with.AlwaysOn = true
		with.Start = func(who *Person) {
			who.Subscribe(traderspost.TradingStream, traderspost.TradingSubscription())
			who.Subscribe(traderspost.MarketStream, traderspost.QuoteSubscription("AAPL"))
		}
		with.Happened = func(_ context.Context, _ *Person, message traderspost.StreamMessage) {
			if heard == nil {
				panic("your code is wrong")
			}
			heard <- message
		}
	}
}

func TestYourOwnCodeHearsOrdersAndPricesWithNoDevice(t *testing.T) {
	heard := make(chan traderspost.StreamMessage, 10)
	c, fake := startLive(t, yourCode(heard))
	c.signIn()
	for endpoint, kind := range map[string]string{"trading": "order", "market": "quote"} {
		up := fake.socket(endpoint, 1)
		message := order(up.next(t, "subscribe")["given"])
		message["type"] = kind
		up.say(message)
	}
	got := []string{(<-heard).StreamType(), (<-heard).StreamType()}
	slices.Sort(got)
	equal(t, fmt.Sprint(got), "[order quote]")
}

func TestYourOwnCodeDoesNotStopTheServer(t *testing.T) {
	c, fake := startLive(t, yourCode(nil))
	one := c.phone(c.signIn(), "trading")
	up := fake.socket("trading", 1)
	up.say(order(up.next(t, "subscribe")["given"]))
	one.subscribe(frame{"channels": []string{"orders"}})
	up.say(order(up.next(t, "subscribe")["given"]))
	equal(t, one.next()["type"], any("order"))
}

func TestALostConnectionToTradersPostDisconnectsTheDevices(t *testing.T) {
	heard := make(chan traderspost.StreamMessage, 10)
	c, fake := startLive(t, yourCode(heard))
	token := c.signIn()
	one := c.phone(token, "trading")
	fake.socket("trading", 1).CloseNow()
	equal(t, one.closed(), closeRestart)
	// It comes back, and so does what your own code asked for.
	again := c.phone(token, "trading")
	again.subscribe(frame{"channels": []string{"orders"}})
	up := fake.socket("trading", 2)
	up.say(order(up.next(t, "subscribe")["given"]))
	equal(t, (<-heard).StreamType(), "order")
}

func TestSigningOutEndsTheLiveDataOfThatDeviceAlone(t *testing.T) {
	c, fake := startLive(t, nil)
	leaves, stays := c.signIn(), c.signIn()
	one, two := c.phone(leaves, "market"), c.phone(stays, "market")
	two.subscribe(frame{"channels": []string{"quotes"}, "symbols": []string{"AAPL"}})
	waiting := c.open(leaves)["market"]
	c.call("POST", "/oauth/revoke", "", url.Values{"token": {leaves}}.Encode())
	equal(t, one.closed(), closeRemoved)
	if _, _, err := dial(waiting); err == nil {
		t.Error("A ticket worked after signing out.")
	}
	up := fake.socket("market", 1)
	up.say(frame{"type": "quote", "subscriptions": []any{up.next(t, "subscribe")["given"]}})
	equal(t, two.next()["type"], any("quote"))
}

func TestTheOthersGoOnWithATokenThatStillWorks(t *testing.T) {
	c, fake := startLive(t, nil)
	c.signIn()
	stays := c.signIn()
	gone := c.phone(c.signIn(), "market")
	_ = gone
	two := c.phone(stays, "market")
	up := fake.socket("market", 1)
	fake.changes.Lock()
	fake.refused[up.token] = true
	fake.changes.Unlock()
	_ = up.Close(closeRemoved, "access_removed")
	equal(t, two.closed(), closeRestart)
	c.phone(stays, "market").subscribe(frame{"channels": []string{"quotes"}, "symbols": []string{"AAPL"}})
	if again := fake.socket("market", 2); again.token == up.token {
		t.Error("It went on with the token that was refused.")
	}
}

func TestATicketWorksOnceAndOnlyForItsEndpoint(t *testing.T) {
	c, _ := startLive(t, nil)
	endpoints := c.open(c.signIn())
	wrong := map[string]string{"url": strings.Replace(endpoints["market"]["url"], "market", "trading", 1), "ticket": endpoints["market"]["ticket"]}
	if _, _, err := dial(wrong); err == nil {
		t.Error("The ticket of one endpoint opened another.")
	}
	socket, _, err := dial(endpoints["trading"])
	if err != nil {
		t.Fatal(err)
	}
	defer socket.CloseNow()
	if _, _, err := dial(endpoints["trading"]); err == nil {
		t.Error("A ticket worked twice.")
	}
}

func TestADeviceRenewsWithItsOwnTicketOnly(t *testing.T) {
	c, _ := startLive(t, nil)
	mine, other := c.signIn(), c.signIn()
	one := c.phone(mine, "market")
	one.ask(frame{"op": "reauthorize", "id": "r", "ticket": c.open(other)["market"]["ticket"]})
	equal(t, one.next()["type"], any("error"))
	one.ask(frame{"op": "reauthorize", "id": "r", "ticket": c.open(mine)["market"]["ticket"]})
	equal(t, one.next()["type"], any("reauthorized"))
}

func TestTheClientNeverGetsATicketOrAnAddressOfTradersPost(t *testing.T) {
	c, fake := startLive(t, nil)
	got := c.call("POST", "/v1/streaming/sessions", c.signIn(), "{}").Body.String()
	for _, secret := range []string{"access-", strings.TrimPrefix(fake.server.URL, "http://")} {
		if strings.Contains(got, secret) {
			t.Errorf("The answer has %q in it: %s", secret, got)
		}
	}
	if !strings.Contains(got, `"extra":1`) {
		t.Error("What this server does not know was left out.")
	}
}

func TestYourOwnCodeCanChangeOrRefuseAnOrder(t *testing.T) {
	var after []int
	c, fake := startLive(t, func(with *Config) {
		with.Allowed = append(slices.Clone(allowed), Allow{"POST", regexp.MustCompile(`^/v1/connection-accounts/[^/]+/orders$`)})
		with.Before = func(_ context.Context, change *Change) error {
			if strings.Contains(string(change.Body), "GME") {
				return Refuse(http.StatusForbidden, "not_this_one", "This app does not trade it.")
			}
			change.Body = []byte(strings.Replace(string(change.Body), "100", "10", 1))

			return nil
		}
		with.After = func(_ context.Context, change *Change) { after = append(after, change.Status) }
	})
	token := c.signIn()
	equal(t, c.call("POST", "/v1/connection-accounts/a/orders", token, `{"symbol": "GME"}`).Code, 403)
	equal(t, c.call("POST", "/v1/connection-accounts/a/orders", token, `{"symbol": "AAPL", "quantity": "100"}`).Code, 201)
	equal(t, fmt.Sprint(fake.orders), `[{"symbol": "AAPL", "quantity": "10"}]`)
	equal(t, fmt.Sprint(after), "[201]")
}
