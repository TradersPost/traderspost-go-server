// An example of your own code: it tells of every fill. With ALWAYS_ON it does so when no app is open too. Change notify to send it where you want it.

package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"

	"github.com/TradersPost/traderspost-go-sdk"

	"github.com/TradersPost/traderspost-go-server/server"
)

// notify is where an alert goes. Here it is only printed. A mail, a text message or a chat goes in its place.
func notify(_ context.Context, _ *server.Person, text string) {
	log.Print(text)
}

type alerts struct {
	notify func(ctx context.Context, who *server.Person, text string)

	lock sync.Mutex
	// filled is how much of each order was filled when it was last heard of.
	filled map[string]string
	// known are the accounts whose orders were heard of before.
	known map[string]bool
}

func newAlerts(notify func(ctx context.Context, who *server.Person, text string)) *alerts {
	return &alerts{notify: notify, filled: map[string]string{}, known: map[string]bool{}}
}

func (a *alerts) happened(ctx context.Context, who *server.Person, message traderspost.StreamMessage) {
	switch message := message.(type) {
	case *traderspost.OrderMessage:
		if order := message.Data.Order; a.news(who, message.Context, order) {
			text := describe(order)
			if fill := message.Data.Fill; fill != nil {
				text = fmt.Sprintf("Filled: %s %s %s at %s.", order.Side, fill.Quantity, order.Symbol, fill.Price)
			}
			a.notify(ctx, who, text)
		}
	case *traderspost.SnapshotMessage:
		if message.Channel != traderspost.StreamChannelOrders {
			return
		}
		// The first one says what was there before. A later one comes after an interruption, and tells what was missed.
		account := keyOf(who, message.Context)
		a.lock.Lock()
		missed := a.known[account]
		a.known[account] = missed || message.Part == message.Parts
		a.lock.Unlock()
		for _, order := range message.Data.Orders {
			if a.news(who, message.Context, order) && missed {
				a.notify(ctx, who, describe(order))
			}
		}
	}
}

// news is whether more of the order is filled than was known.
func (a *alerts) news(who *server.Person, account traderspost.StreamContext, order traderspost.Order) bool {
	if order.Id == nil {
		return false
	}
	key := keyOf(who, account) + " " + *order.Id
	a.lock.Lock()
	defer a.lock.Unlock()
	before := a.filled[key]
	a.filled[key] = order.FilledQuantity

	return order.FilledQuantity != before && strings.Trim(order.FilledQuantity, "0.") != ""
}

func keyOf(who *server.Person, account traderspost.StreamContext) string {
	return who.AccountID + " " + account.ConnectionAccountID + " " + string(account.Mode)
}

func describe(order traderspost.Order) string {
	text := fmt.Sprintf("Filled: %s %s %s", order.Side, order.FilledQuantity, order.Symbol)
	if order.AverageFillPrice != nil {
		text += " at " + *order.AverageFillPrice
	}

	return text + "."
}
