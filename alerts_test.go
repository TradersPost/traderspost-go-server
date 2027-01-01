package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/TradersPost/traderspost-go-sdk"

	"github.com/TradersPost/traderspost-go-server/server"
)

func TestAFillIsToldOnceAlsoWhenItWasMissed(t *testing.T) {
	var told []string
	a := newAlerts(func(_ context.Context, _ *server.Person, text string) { told = append(told, text) })
	who := &server.Person{AccountID: "one"}
	account := traderspost.StreamContext{ConnectionAccountID: "a", Mode: "paper"}
	order := func(id, filled string) traderspost.Order {
		price := "200"

		return traderspost.Order{Id: &id, Symbol: "AAPL", Side: "buy", FilledQuantity: filled, AverageFillPrice: &price}
	}
	snapshot := func(orders ...traderspost.Order) {
		a.happened(t.Context(), who, &traderspost.SnapshotMessage{Channel: traderspost.StreamChannelOrders, Context: account, Part: 1, Parts: 1, Data: traderspost.SnapshotData{Orders: orders}})
	}
	changed := func(order traderspost.Order, fill *traderspost.StreamFill) {
		a.happened(t.Context(), who, &traderspost.OrderMessage{Context: account, Data: traderspost.OrderData{Order: order, Fill: fill}})
	}
	snapshot(order("before", "5"), order("works", "0"))
	changed(order("works", "0"), nil)
	changed(order("works", "3"), &traderspost.StreamFill{Quantity: "3", Price: "199"})
	changed(order("works", "3"), nil) // the same once more
	snapshot(order("before", "5"), order("works", "10"))
	snapshot(order("before", "5"), order("works", "10"))
	want := "[Filled: buy 3 AAPL at 199. Filled: buy 10 AAPL at 200.]"
	if got := fmt.Sprint(told); got != want {
		t.Errorf("Told %s and not %s", got, want)
	}
}
