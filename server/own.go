// Your own code runs for a person while it is wanted, and in one process at a time.

package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

const (
	// A process that dies without a word keeps its people this long. Then another process goes on.
	claimLasts = time.Minute
	claimEvery = 15 * time.Second
	// What your own code may be behind.
	ownBehind = 8192
)

// own is your own code while it runs for a person in this process.
type own struct {
	stop  context.CancelFunc
	ended chan struct{}
	heard chan traderspost.StreamMessage
}

func (o *own) hear(message traderspost.StreamMessage) {
	select {
	case o.heard <- message:
	default:
		log.Printf("Your own code is too slow: a message of type %s was dropped", message.StreamType())
	}
}

// Subscribe gets your own code live data, which Config.Happened is told. Call it in Config.Start, or later while your own code runs.
func (p *Person) Subscribe(endpoint traderspost.StreamEndpoint, subscription traderspost.StreamSubscription) {
	p.lock.Lock()
	defer p.lock.Unlock()
	if p.own.Load() == nil {
		log.Print("Nothing was subscribed: your own code does not run for this person here. Subscribe in Start.")

		return
	}
	p.count++
	subscription.ID = fmt.Sprintf("own-%d", p.count)
	p.owned[endpoint] = append(p.owned[endpoint], subscription)
	one := p.lineLocked(endpoint)
	one.lock.Lock()
	defer one.lock.Unlock()
	if one.stream != nil {
		one.stream.Subscribe(subscription)
	}
}

// need sees to it that your own code runs somewhere. It needs the lock of the person.
func (p *Person) need() {
	app := p.relay.gate.app
	if app.Start == nil || app.Happened == nil || p.working || p.ctx.Err() != nil {
		return
	}
	p.working = true
	p.relay.working.Go(p.work)
}

// wanted needs the lock of the person.
func (p *Person) wanted() bool {
	return p.ctx.Err() == nil && (p.relay.gate.app.AlwaysOn || p.devices > 0 || time.Since(p.lastLeft) < p.relay.linger)
}

// work runs your own code for as long as it is wanted and this process has the claim. The others ask for the claim too, and get it when this
// one gives it back or dies.
func (p *Person) work() {
	vault, key, holder := p.relay.gate.vault, "own/"+hash(p.key), rand.Text()
	var running *own
	var claimed time.Time
	end := func() {
		running.stop()
		// The claim stays until your own code has stopped. Otherwise two processes could do the same.
		for stopped := false; !stopped; {
			select {
			case <-running.ended:
				stopped = true
			case <-time.After(p.relay.claimEvery):
				if mine, err := vault.claim(context.Background(), key, holder, p.relay.claimLasts); err != nil || !mine {
					log.Printf("Your own code is slow to stop, and may run in another process by now: %v", err)
				}
			}
		}
		p.ended()
		running = nil
		vault.giveBack(key, holder)
	}
	for {
		p.lock.Lock()
		wanted := p.wanted()
		if !wanted && running == nil {
			p.working = false
			p.lock.Unlock()

			return
		}
		p.lock.Unlock()
		if !wanted {
			end()

			continue
		}
		asked := time.Now()
		mine, err := vault.claim(p.ctx, key, holder, p.relay.claimLasts)
		switch {
		case err != nil && p.ctx.Err() == nil:
			log.Printf("The store did not say who runs your own code: %v", err)
			// Nobody else gets the claim before it is over. It stops while there is time to ask once more.
			mine = running != nil && time.Since(claimed) < p.relay.claimLasts-p.relay.claimEvery-storeWait
		case mine:
			claimed = asked
		}
		switch {
		case mine && running == nil:
			running = p.begin()
		case !mine && running != nil:
			end()
		}
		select {
		case <-p.ctx.Done():
		case <-p.look:
		case <-time.After(p.relay.claimEvery):
		}
	}
}

func (v *vault) claim(ctx context.Context, key, holder string, lasts time.Duration) (bool, error) {
	ctx, stop := context.WithTimeout(ctx, storeWait)
	defer stop()

	return v.Claim(ctx, key, holder, lasts)
}

// begin starts your own code. It has a queue of its own, so slow code holds up no device.
func (p *Person) begin() *own {
	ctx, stop := context.WithCancel(p.ctx)
	o := &own{stop: stop, ended: make(chan struct{}), heard: make(chan traderspost.StreamMessage, ownBehind)}
	p.own.Store(o)
	go func() {
		defer close(o.ended)
		app := p.relay.gate.app
		p.guard(func() { app.Start(p) })
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case message := <-o.heard:
				p.guard(func() { app.Happened(ctx, p, message) })
			}
		}
	}()

	return o
}

// ended takes away what your own code subscribed to.
func (p *Person) ended() {
	p.lock.Lock()
	p.own.Store(nil)
	for endpoint, owned := range p.owned {
		if one := p.lines[endpoint]; one != nil {
			one.lock.Lock()
			for _, subscription := range owned {
				if one.stream != nil {
					one.stream.Unsubscribe(subscription.ID)
				}
			}
			one.lock.Unlock()
		}
		delete(p.owned, endpoint)
	}
	p.lock.Unlock()
	p.settle()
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

// watch is for a server that is always on: it finds everybody who is signed in, when it starts and then once a minute, as they may have
// signed in or out in another process.
func (r *relay) watch() {
	for {
		if err := r.look(); err != nil && r.ctx.Err() == nil {
			log.Printf("The store did not say who is signed in: %v", err)
		}
		select {
		case <-r.ctx.Done():
			return
		case <-time.After(checkEvery):
		}
	}
}

func (r *relay) look() error {
	// Those that are known before the store is asked: one that comes meanwhile is not gone.
	g := r.gate
	g.lock.Lock()
	gone := map[string]*session{}
	for _, who := range g.sessions {
		gone[who.at()] = who
	}
	g.lock.Unlock()
	ctx, stop := context.WithTimeout(r.ctx, storeWait)
	keys, err := g.vault.Keys(ctx, "session/")
	stop()
	if err != nil {
		return err
	}
	for _, key := range keys {
		delete(gone, key)
		if r.ctx.Err() != nil {
			return nil
		}
		who, err := g.find(r.ctx, key[len("session/"):], false)
		if err != nil {
			return err
		}
		if who == nil {
			continue
		}
		if _, err := r.joined(r.ctx, who); errors.Is(err, traderspost.ErrAuthentication) {
			g.forget(who)
		} else if err != nil && r.ctx.Err() == nil {
			log.Printf("Your own code does not run yet for somebody, and is tried again: %v", err)
		}
	}
	for _, who := range gone {
		g.drop(who)
	}

	return nil
}
