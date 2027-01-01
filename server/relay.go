// The relay holds the live connections to TradersPost, and shares them.
//
// The devices of a person connect to this server, and to them it looks like the stream of TradersPost. Behind it there is one connection for each kind
// of data, for all of their devices and for your own code, which also gets its data when no device is there. What a device subscribes to stays its own, so
// TradersPost sends each its own snapshot. Nothing here knows what your app does.

package server

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
	"github.com/coder/websocket"
)

const (
	subprotocol = "traderspost.v1"
	// A ticket opens one connection, soon after it was given.
	ticketLasts = time.Minute
	// A device shows this often that it may still see the account: TradersPost is asked with the token of that device.
	deviceLasts = 15 * time.Minute
	// A device pings every 20 seconds or so.
	deviceSilent = 75 * time.Second
	// How long a device waits for the connection to TradersPost.
	helloWait = 10 * time.Second
	// What a device may be behind before it is cut off. It then connects again and gets a snapshot.
	deviceBehind = 1024
	// What your own code may be behind.
	ownBehind = 8192
	// TradersPost answers a repeated resync within 5 seconds with a refusal, and so does this server.
	resyncEvery = 5 * time.Second
	longestWait = 30 * time.Second
)

// The close codes of the stream of TradersPost.
const (
	closeProtocol     websocket.StatusCode = 4400
	closeSessionEnded websocket.StatusCode = 4401
	closeRemoved      websocket.StatusCode = 4403
	closeIdle         websocket.StatusCode = 4410
	closeRestart      websocket.StatusCode = 4503
	closeBehind       websocket.StatusCode = 4509
)

type ticket struct {
	who      *session
	person   *Person
	endpoint traderspost.StreamEndpoint
	ends     time.Time
}

type relay struct {
	gate *gate
	// ctx ends when the server stops.
	ctx context.Context

	lock    sync.Mutex
	tickets map[string]ticket
	people  map[string]*Person
}

func newRelay(ctx context.Context, g *gate) *relay {
	return &relay{gate: g, ctx: ctx, tickets: map[string]ticket{}, people: map[string]*Person{}}
}

// Person is a TradersPost account that is signed in, with the permissions it gave, on one or more devices.
type Person struct {
	// AccountID and Name are those of the TradersPost account.
	AccountID, Name string
	// Client is the SDK for this person, for your own calls.
	Client *traderspost.Client

	relay *relay
	key   string
	ctx   context.Context
	stop  context.CancelFunc
	heard chan traderspost.StreamMessage

	lock     sync.Mutex
	sessions []*session
	lines    map[traderspost.StreamEndpoint]*line
	owned    map[traderspost.StreamEndpoint][]traderspost.StreamSubscription
}

// Subscribe gets your own code live data, which Config.Happened is told, for as long as the person is signed in, with no device needed.
func (p *Person) Subscribe(endpoint traderspost.StreamEndpoint, subscription traderspost.StreamSubscription) {
	p.lock.Lock()
	defer p.lock.Unlock()
	subscription.ID = fmt.Sprintf("own-%d", len(p.owned[endpoint])+1)
	p.owned[endpoint] = append(p.owned[endpoint], subscription)
	one := p.lineLocked(endpoint)
	one.lock.Lock()
	defer one.lock.Unlock()
	if one.stream != nil {
		one.stream.Subscribe(subscription)
	}
}

// --- Who is there ---------------------------------------------------------------------------------------------------------------------

// joined finds the person of a sign-in, or makes them. Two sign-ins share only when they are for the same account and with the same permissions.
func (r *relay) joined(ctx context.Context, who *session) (*Person, error) {
	who.joining.Lock()
	defer who.joining.Unlock()
	if who.over {
		return nil, errSignInEnded
	}
	if who.person != nil {
		return who.person, nil
	}
	client, err := r.gate.clientOf(who.accessToken)
	if err != nil {
		return nil, err
	}
	account, err := client.Account.Get(ctx)
	if err != nil {
		return nil, err
	}
	may := make([]string, len(who.scopes))
	for i, scope := range who.scopes {
		may[i] = string(scope)
	}
	slices.Sort(may)
	key := account.Id + " " + strings.Join(may, " ")

	r.lock.Lock()
	p := r.people[key]
	made := p == nil
	if made {
		p = &Person{
			AccountID: account.Id, Name: account.Name, relay: r, key: key,
			heard: make(chan traderspost.StreamMessage, ownBehind),
			lines: map[traderspost.StreamEndpoint]*line{},
			owned: map[traderspost.StreamEndpoint][]traderspost.StreamSubscription{},
		}
		p.ctx, p.stop = context.WithCancel(r.ctx)
		if p.Client, err = r.gate.clientOf(p.accessToken); err != nil {
			r.lock.Unlock()

			return nil, err
		}
		r.people[key] = p
	}
	p.lock.Lock()
	p.sessions = append(p.sessions, who)
	p.lock.Unlock()
	who.person = p
	r.lock.Unlock()
	if made {
		go p.listen()
	}

	return p, nil
}

// left ends the live data of a sign-in. The other devices of the person go on, and nothing is left when there are none.
func (r *relay) left(who *session) {
	who.joining.Lock()
	p := who.person
	who.person, who.over = nil, true
	who.joining.Unlock()
	if p == nil {
		return
	}
	r.lock.Lock()
	maps.DeleteFunc(r.tickets, func(_ string, one ticket) bool { return one.who == who })
	p.lock.Lock()
	p.sessions = slices.DeleteFunc(p.sessions, func(one *session) bool { return one == who })
	over := len(p.sessions) == 0
	if over && r.people[p.key] == p {
		delete(r.people, p.key)
	}
	lines := slices.Collect(maps.Values(p.lines))
	p.lock.Unlock()
	r.lock.Unlock()
	for _, one := range lines {
		one.end(closeRemoved, "access_removed", func(d *device) bool { return d.who == who })
	}
	if over {
		p.stop()
	}
}

// accessToken is a token of any sign-in of the person that is not over.
func (p *Person) accessToken(ctx context.Context) (string, error) {
	token, _, err := p.tokenOf(ctx)

	return token, err
}

func (p *Person) tokenOf(ctx context.Context) (string, *session, error) {
	p.lock.Lock()
	sessions := slices.Clone(p.sessions)
	p.lock.Unlock()
	var last error = errSignInEnded
	for _, who := range sessions {
		if who.ends.Before(time.Now()) {
			p.relay.left(who)

			continue
		}
		token, err := who.accessToken(ctx)
		if err == nil {
			return token, who, nil
		}
		last = err
		if errors.Is(err, errSignInEnded) {
			p.relay.left(who)
		}
	}

	return "", nil, last
}

// last puts a sign-in behind the others of the person, so that another one is used first.
func (p *Person) last(who *session) {
	p.lock.Lock()
	defer p.lock.Unlock()
	if at := slices.Index(p.sessions, who); at >= 0 {
		p.sessions = append(slices.Delete(p.sessions, at, at+1), who)
	}
}

// listen gives your own code what it subscribed to. It has a queue of its own, so slow code holds up no device.
func (p *Person) listen() {
	app := p.relay.gate.app
	if app.SignedIn == nil || app.Happened == nil {
		return
	}
	p.guard(func() { app.SignedIn(p) })
	for {
		select {
		case <-p.ctx.Done():
			return
		case message := <-p.heard:
			p.guard(func() { app.Happened(p.ctx, p, message) })
		}
	}
}

// guard keeps the server up when your own code panics.
func (p *Person) guard(do func()) {
	defer func() {
		if failed := recover(); failed != nil {
			log.Printf("Your own code failed: %v\n%s", failed, debug.Stack())
		}
	}()
	do()
}

// --- The connection to TradersPost ----------------------------------------------------------------------------------------------------

// line is one connection to TradersPost, for one kind of data of one person.
type line struct {
	person   *Person
	endpoint traderspost.StreamEndpoint
	stop     context.CancelFunc
	client   *traderspost.Client

	lock sync.Mutex
	// using is the sign-in whose token this connection was opened with.
	using   *session
	stream  *traderspost.Stream
	hello   map[string]json.RawMessage
	ready   chan struct{} // closed when there is a hello
	devices map[*device]bool
	// asked has the subscriptions of devices by the id this server gave them, and known has all by the id that TradersPost gave them.
	asked map[string]*subscription
	known map[string]*subscription
	count int
}

// subscription is one of a device, or of your own code when it has none.
type subscription struct {
	device *device
	// id is what the device calls it, and command the id of its subscribe.
	id, command string
	what        traderspost.StreamSubscription
	// upstream is the id this server gave it at TradersPost. A resync gives it another.
	upstream string
	again    bool
	resynced time.Time
}

// lineLocked needs the lock of the person.
func (p *Person) lineLocked(endpoint traderspost.StreamEndpoint) *line {
	if one := p.lines[endpoint]; one != nil {
		return one
	}
	ctx, stop := context.WithCancel(p.ctx)
	one := &line{person: p, endpoint: endpoint, stop: stop, devices: map[*device]bool{}}
	one.reset()
	one.client, _ = p.relay.gate.clientOf(one.accessToken) // the same settings made p.Client
	p.lines[endpoint] = one
	go one.run(ctx)

	return one
}

func (l *line) reset() {
	l.stream, l.hello, l.ready = nil, nil, make(chan struct{})
	l.asked, l.known = map[string]*subscription{}, map[string]*subscription{}
}

func (l *line) accessToken(ctx context.Context) (string, error) {
	token, who, err := l.person.tokenOf(ctx)
	l.lock.Lock()
	defer l.lock.Unlock()
	l.using = who

	return token, err
}

// run keeps the connection. The SDK connects again by itself, and this does when the SDK gives up, such as when the sign-in it used is over.
func (l *line) run(ctx context.Context) {
	for failures := 0; ctx.Err() == nil; {
		l.person.lock.Lock()
		l.lock.Lock()
		stream := traderspost.NewStream(l.client.Streaming, l.endpoint)
		l.stream = stream
		for _, one := range l.person.owned[l.endpoint] {
			stream.Subscribe(one)
		}
		l.lock.Unlock()
		l.person.lock.Unlock()

		started := time.Now()
		code, reason := closeRestart, "going_away"
		for message, err := range stream.Messages(ctx) {
			switch {
			case errors.Is(err, traderspost.ErrStreamIdle):
				code, reason = closeIdle, "idle"
			case err != nil && ctx.Err() == nil:
				log.Printf("The %s connection to TradersPost ended: %v", l.endpoint, err)
				l.another(err)
			case err == nil:
				l.take(message)
			}
		}
		l.end(code, reason, nil)
		if time.Since(started) > longestWait {
			failures = 0
		}
		select {
		case <-ctx.Done():
		case <-time.After(min(longestWait, time.Second<<min(failures, 5))):
		}
		failures++
	}
	l.end(closeRemoved, "access_removed", nil)
}

// another moves on to another device of the person when TradersPost does not take the sign-in of this one any more.
func (l *line) another(err error) {
	l.lock.Lock()
	who := l.using
	l.lock.Unlock()
	switch {
	case who == nil:
	case errors.Is(err, traderspost.ErrAuthentication):
		l.person.relay.left(who)
	case errors.Is(err, traderspost.ErrStreamAccessRemoved):
		l.person.last(who)
	}
}

// take gives a message to whom it is for.
func (l *line) take(message traderspost.StreamMessage) {
	switch message := message.(type) {
	case *traderspost.ReconnectingMessage:
		log.Printf("The %s connection to TradersPost was lost (%s), and is made again: %v", l.endpoint, message.Reason, message.Err)
		// The devices would think that they are connected, with prices that are old. They connect again, and get a snapshot.
		l.end(closeRestart, "going_away", nil)

		return
	case *traderspost.HelloMessage:
		l.lock.Lock()
		defer l.lock.Unlock()
		l.hello = fields(message.Raw())
		select {
		case <-l.ready:
		default:
			close(l.ready)
		}

		return
	case *traderspost.SubscribedMessage:
		l.subscribed(message)

		return
	case *traderspost.ErrorMessage:
		l.refused(message)

		return
	case *traderspost.ReauthorizedMessage, *traderspost.PongMessage, *traderspost.GoodbyeMessage:
		return
	}
	raw := message.Raw()
	if raw == nil {
		return // the SDK made it for itself
	}
	frame := fields(raw)
	var ids []string
	_ = json.Unmarshal(frame["subscriptions"], &ids)
	own := false
	l.lock.Lock()
	defer l.lock.Unlock()
	if ended, ok := message.(*traderspost.AckMessage); ok {
		// Only one that ended by itself is news: the others were asked for, and are answered already.
		if one := l.known[ended.SubscriptionID]; one != nil && one.device != nil {
			l.forget(one)
			frame["subscription_id"] = encoded(one.id)
			delete(frame, "id")
			one.device.write(frame)
		}

		return
	}
	if _, about := message.(*traderspost.AccessChangedMessage); about {
		for d := range l.devices {
			d.write(frame)
		}
		own = true
	}
	theirs := map[*device][]string{}
	for _, id := range ids {
		switch one := l.known[id]; {
		case one == nil:
		case one.device == nil:
			own = true
		default:
			theirs[one.device] = append(theirs[one.device], one.id)
			if _, ok := message.(*traderspost.SnapshotMessage); ok && one.again {
				frame["reason"] = encoded("client_requested")
			}
		}
	}
	for d, ids := range theirs {
		mine := maps.Clone(frame)
		mine["subscriptions"] = encoded(ids)
		d.number(mine)
		d.write(mine)
	}
	if own {
		select {
		case l.person.heard <- message:
		default:
			log.Printf("Your own code is too slow: a message of type %s was dropped", message.StreamType())
		}
	}
}

func (l *line) subscribed(message *traderspost.SubscribedMessage) {
	l.lock.Lock()
	defer l.lock.Unlock()
	one := l.asked[message.ID]
	if one == nil {
		if strings.HasPrefix(message.ID, "own-") {
			l.known[message.SubscriptionID] = &subscription{}
		}

		return
	}
	l.known[message.SubscriptionID] = one
	if one.again {
		return // the device has its answer from the first time
	}
	frame := fields(message.Raw())
	frame["id"], frame["subscription_id"] = encoded(one.command), encoded(one.id)
	one.device.write(frame)
}

func (l *line) refused(message *traderspost.ErrorMessage) {
	l.lock.Lock()
	defer l.lock.Unlock()
	one := l.asked[message.ID]
	if one == nil {
		log.Printf("TradersPost refused %q: %s", message.ID, message.Message)

		return
	}
	l.forget(one)
	frame := fields(message.Raw())
	frame["id"] = encoded(one.command)
	one.device.write(frame)
}

// forget needs the lock.
func (l *line) forget(one *subscription) {
	delete(l.asked, one.upstream)
	delete(one.device.subscriptions, one.id)
	maps.DeleteFunc(l.known, func(_ string, other *subscription) bool { return other == one })
}

// end disconnects the devices that which picks, or all of them.
func (l *line) end(code websocket.StatusCode, reason string, which func(*device) bool) {
	l.lock.Lock()
	defer l.lock.Unlock()
	for d := range l.devices {
		if which == nil || which(d) {
			d.end(code, reason)
		}
	}
	if which == nil {
		// What TradersPost called them ends with the connection.
		l.known, l.hello = map[string]*subscription{}, nil
		select {
		case <-l.ready:
			l.ready = make(chan struct{})
		default:
		}
	}
}

// --- The connection of a device -------------------------------------------------------------------------------------------------------

type device struct {
	who    *session
	line   *line
	socket *websocket.Conn
	send   chan []byte
	// ended is closed once, with why.
	ended  chan struct{}
	once   sync.Once
	code   websocket.StatusCode
	reason string

	// What follows is under the lock of the line.
	subscriptions map[string]*subscription
	// Each device gets numbers of its own, without the gaps that the messages of others would leave.
	numbers map[string]int64
}

// session answers the call that opens the live data. It goes to TradersPost with the token of the device, so somebody who lost access gets no further.
// Then the addresses and the tickets of TradersPost are replaced by those of this server.
func (r *relay) session(w http.ResponseWriter, q *http.Request, who *session, answer *http.Response, content []byte) error {
	body := fields(content)
	var endpoints map[string]map[string]json.RawMessage
	if answer.StatusCode != http.StatusCreated || json.Unmarshal(body["endpoints"], &endpoints) != nil {
		return errNotASession
	}
	p, err := r.joined(q.Context(), who)
	if err != nil {
		return err
	}
	at := "ws" + strings.TrimPrefix(r.gate.address, "http")
	ends := time.Now().Add(ticketLasts)
	r.lock.Lock()
	maps.DeleteFunc(r.tickets, func(_ string, one ticket) bool { return one.ends.Before(time.Now()) })
	for name, endpoint := range endpoints {
		secret := rand.Text()
		r.tickets[hash(secret)] = ticket{who, p, traderspost.StreamEndpoint(name), ends}
		endpoint["url"], endpoint["ticket"], endpoint["expires_at"] = encoded(at+"/stream/"+name), encoded(secret), encoded(ends.UTC())
	}
	r.lock.Unlock()
	body["endpoints"] = encoded(endpoints)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, body)

	return nil
}

var errNotASession = errors.New("not a streaming session")

// take gives a ticket once.
func (r *relay) take(secret string, endpoint traderspost.StreamEndpoint) (ticket, bool) {
	r.lock.Lock()
	defer r.lock.Unlock()
	key := hash(secret)
	one, found := r.tickets[key]
	delete(r.tickets, key)

	return one, found && one.endpoint == endpoint && one.ends.After(time.Now())
}

// connect is where a device connects. A browser can send the ticket only as a protocol, and others send a header. It is not a cookie, so any page may ask.
func (r *relay) connect(w http.ResponseWriter, q *http.Request) error {
	_, secret, _ := strings.Cut(q.Header.Get("Authorization"), " ")
	for _, protocol := range strings.Split(q.Header.Get("Sec-WebSocket-Protocol"), ",") {
		if found, ok := strings.CutPrefix(strings.TrimSpace(protocol), "ticket."); ok {
			secret = found
		}
	}
	one, ok := r.take(secret, traderspost.StreamEndpoint(q.PathValue("endpoint")))
	if !ok {
		return &refused{http.StatusUnauthorized, "unauthorized", "Open a new streaming session."}
	}
	socket, err := websocket.Accept(w, q, &websocket.AcceptOptions{Subprotocols: []string{subprotocol}, InsecureSkipVerify: true})
	if err != nil {
		return nil // it is answered already
	}
	d := &device{
		who: one.who, socket: socket, send: make(chan []byte, deviceBehind), ended: make(chan struct{}),
		subscriptions: map[string]*subscription{}, numbers: map[string]int64{},
	}
	d.serve(r.ctx, one)

	return nil
}

func (d *device) serve(ctx context.Context, one ticket) {
	p := one.person
	p.lock.Lock()
	if !slices.Contains(p.sessions, d.who) {
		p.lock.Unlock()
		_ = d.socket.Close(closeRemoved, "access_removed")

		return
	}
	l := p.lineLocked(one.endpoint)
	l.lock.Lock()
	d.line = l
	l.devices[d] = true
	ready := l.ready
	l.lock.Unlock()
	p.lock.Unlock()
	defer d.leave()

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	written := make(chan struct{})
	go func() {
		defer close(written)
		d.writeAll(ctx)
		stop()
	}()
	select {
	case <-ready:
		renew := time.AfterFunc(deviceLasts, func() { d.end(closeSessionEnded, "session_expired") })
		defer renew.Stop()
		d.greet()
		d.readAll(ctx, renew)
	case <-time.After(helloWait):
		d.end(closeRestart, "going_away")
	case <-d.ended:
	}
	d.end(websocket.StatusNormalClosure, "")
	<-written
}

func (d *device) greet() {
	d.line.lock.Lock()
	defer d.line.lock.Unlock()
	hello := maps.Clone(d.line.hello)
	if hello == nil {
		d.end(closeRestart, "going_away") // it was lost in the meantime

		return
	}
	hello["session_id"], hello["expires_at"] = encoded(rand.Text()), encoded(time.Now().Add(deviceLasts).UTC())
	d.write(hello)
}

// leave takes the device off the line, and ends the line when nobody needs it any more.
func (d *device) leave() {
	l := d.line
	l.person.lock.Lock()
	defer l.person.lock.Unlock()
	l.lock.Lock()
	defer l.lock.Unlock()
	delete(l.devices, d)
	for _, one := range slices.Collect(maps.Values(d.subscriptions)) {
		if l.stream != nil {
			l.stream.Unsubscribe(one.upstream)
		}
		l.forget(one)
	}
	if len(l.devices) == 0 && len(l.person.owned[l.endpoint]) == 0 && l.person.lines[l.endpoint] == l {
		delete(l.person.lines, l.endpoint)
		l.stop()
	}
}

// command is what a device can ask, as at TradersPost.
type command struct {
	Op             string                       `json:"op"`
	ID             string                       `json:"id"`
	SubscriptionID string                       `json:"subscription_id"`
	Ticket         string                       `json:"ticket"`
	Channels       []traderspost.StreamChannel  `json:"channels"`
	Symbols        []string                     `json:"symbols"`
	Accounts       accounts                     `json:"accounts"`
	Sources        []string                     `json:"sources"`
	AssetClasses   []traderspost.AssetClass     `json:"asset_classes"`
	Events         []string                     `json:"events"`
	MinIntervalMs  int64                        `json:"min_interval_ms"`
	Timeframe      traderspost.BarTimeframe     `json:"timeframe"`
	Session        traderspost.BarSessionChoice `json:"session"`
}

// accounts are ids, or ids with a mode. "all" is the same as none.
type accounts []traderspost.StreamAccountSelector

func (a *accounts) UnmarshalJSON(raw []byte) error {
	if string(raw) == `"all"` {
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	*a = accounts{}
	for _, item := range items {
		var one struct {
			ID   string                   `json:"connection_account_id"`
			Mode *traderspost.TradingMode `json:"mode"`
		}
		if json.Unmarshal(item, &one.ID) != nil {
			if err := json.Unmarshal(item, &one); err != nil {
				return err
			}
		}
		*a = append(*a, traderspost.StreamAccountSelector{ConnectionAccountID: one.ID, Mode: one.Mode})
	}

	return nil
}

func (d *device) readAll(ctx context.Context, renew *time.Timer) {
	for {
		waiting, stop := context.WithTimeout(ctx, deviceSilent)
		_, raw, err := d.socket.Read(waiting)
		stop()
		if err != nil {
			return
		}
		var asked command
		if json.Unmarshal(raw, &asked) != nil {
			d.end(closeProtocol, "protocol_error")

			return
		}
		d.line.lock.Lock()
		d.do(asked, renew)
		d.line.lock.Unlock()
	}
}

// do needs the lock of the line.
func (d *device) do(asked command, renew *time.Timer) {
	l := d.line
	one := d.subscriptions[asked.SubscriptionID]
	switch asked.Op {
	case "ping":
		d.say("pong", asked.ID, nil)
	case "visibility":
	case "reauthorize":
		next, ok := l.person.relay.take(asked.Ticket, l.endpoint)
		if !ok || next.who != d.who {
			d.refuse(asked.ID, "invalid_ticket", "Open a new streaming session.")

			return
		}
		renew.Reset(deviceLasts)
		d.say("reauthorized", asked.ID, map[string]any{"expires_at": time.Now().Add(deviceLasts).UTC()})
	case "subscribe":
		l.count++
		id := fmt.Sprintf("sub-%d", l.count)
		made := &subscription{device: d, id: id, command: asked.ID, upstream: id, what: traderspost.StreamSubscription{
			ID: id, Channels: asked.Channels, Symbols: asked.Symbols, Accounts: asked.Accounts, Sources: asked.Sources, AssetClasses: asked.AssetClasses,
			Events: asked.Events, MinInterval: time.Duration(asked.MinIntervalMs) * time.Millisecond, Timeframe: asked.Timeframe, Session: asked.Session,
		}}
		if l.stream == nil || l.hello == nil {
			d.end(closeRestart, "going_away")

			return
		}
		l.asked[id], d.subscriptions[id] = made, made
		if l.stream.Subscribe(made.what) == "" {
			l.forget(made)
			d.refuse(asked.ID, "validation_failed", "Quotes and bars need symbols, and bars a timeframe.")
		}
	case "unsubscribe", "resync":
		switch {
		case one == nil:
			d.refuse(asked.ID, "not_found", "There is no such subscription.")

			return
		case asked.Op == "unsubscribe":
			l.stream.Unsubscribe(one.upstream)
			l.forget(one)
			d.say("unsubscribed", asked.ID, map[string]any{"subscription_id": one.id})

			return
		case time.Since(one.resynced) < resyncEvery:
			d.refuse(asked.ID, "rate_limited", "Wait 5 seconds between two of these.")

			return
		}
		// Subscribed once more, which brings a snapshot for this device alone.
		l.stream.Unsubscribe(one.upstream)
		l.forget(one)
		l.count++
		one.upstream, one.again, one.resynced = fmt.Sprintf("sub-%d", l.count), true, time.Now()
		one.what.ID = one.upstream
		l.asked[one.upstream], d.subscriptions[one.id] = one, one
		l.stream.Subscribe(one.what)
	default:
		d.refuse(asked.ID, "invalid_command", "This server does not know this command.")
	}
}

func (d *device) say(kind, id string, more map[string]any) {
	frame := map[string]json.RawMessage{"type": encoded(kind), "ts": encoded(time.Now().UTC())}
	if id != "" {
		frame["id"] = encoded(id)
	}
	for name, value := range more {
		frame[name] = encoded(value)
	}
	d.write(frame)
}

func (d *device) refuse(id, code, message string) {
	d.say("error", id, map[string]any{"code": code, "message": message})
}

// number gives orders and positions the next number of their account. The parts of a snapshot share one.
func (d *device) number(frame map[string]json.RawMessage) {
	if frame["seq"] == nil {
		return
	}
	var context traderspost.StreamContext
	var part int
	_, _ = json.Unmarshal(frame["context"], &context), json.Unmarshal(frame["part"], &part)
	key := context.ConnectionAccountID + " " + string(context.Mode) + " " + string(frame["channel"])
	if part < 2 {
		d.numbers[key]++
	}
	frame["seq"] = encoded(d.numbers[key])
}

// write never waits: one slow device must not hold up the others.
func (d *device) write(frame map[string]json.RawMessage) {
	select {
	case d.send <- encoded(frame):
	default:
		d.end(closeBehind, "slow_consumer")
	}
}

func (d *device) writeAll(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			_ = d.socket.Close(closeRestart, "going_away")

			return
		case <-d.ended:
			d.part(ctx)

			return
		case frame := <-d.send:
			writing, stop := context.WithTimeout(ctx, 10*time.Second)
			err := d.socket.Write(writing, websocket.MessageText, frame)
			stop()
			if err != nil {
				return
			}
		}
	}
}

// part says why before it closes, as TradersPost does.
func (d *device) part(ctx context.Context) {
	if d.code != websocket.StatusNormalClosure {
		goodbye := map[string]any{"type": "goodbye", "ts": time.Now().UTC(), "reason": d.reason}
		if d.code == closeRestart {
			goodbye["reconnect_after_ms"] = 1000
		}
		writing, stop := context.WithTimeout(ctx, time.Second)
		_ = d.socket.Write(writing, websocket.MessageText, encoded(goodbye))
		stop()
	}
	_ = d.socket.Close(cmp.Or(d.code, websocket.StatusNormalClosure), d.reason)
}

func (d *device) end(code websocket.StatusCode, reason string) {
	d.once.Do(func() {
		d.code, d.reason = code, reason
		close(d.ended)
	})
}

func fields(raw []byte) map[string]json.RawMessage {
	var all map[string]json.RawMessage
	_ = json.Unmarshal(raw, &all)

	return all
}

func encoded(value any) json.RawMessage {
	raw, _ := json.Marshal(value) // what is given here can always be written

	return raw
}
