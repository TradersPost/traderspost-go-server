package main

import (
	"cmp"
	"context"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/TradersPost/traderspost-go-sdk"

	"github.com/TradersPost/traderspost-go-server/server"
)

// What the client may call: it can read everything, and open the live data. Anything else is refused, orders too. Add what your app needs, one line
// each, such as {Method: "POST", Path: regexp.MustCompile(`^/v1/connection-accounts/[^/]+/orders$`)}.
var allowed = []server.Allow{
	{Method: "GET", Path: regexp.MustCompile(`^/v1(/[A-Za-z0-9%][A-Za-z0-9._~:=!%-]*)+$`)},
	{Method: "POST", Path: regexp.MustCompile(`^/v1/streaming/sessions$`)},
}

// What the client may ask for. Trading with real money is not in it.
var scopes = []traderspost.Scope{
	traderspost.ScopeReadAccount,
	traderspost.ScopeReadTrading,
	traderspost.ScopeWriteTradingPaper,
	traderspost.ScopeStreamMarket,
	traderspost.ScopeStreamTrading,
}

// app is your own code. Your server starts here.
type app struct {
	alerts *alerts
}

func newApp(ctx context.Context, with server.Config) (*server.Server, error) {
	a := &app{alerts: newAlerts(notify)}
	with.Name, with.Allowed, with.Scopes = "go-server-app", allowed, scopes
	with.Start, with.Happened, with.Before = a.start, a.happened, a.before
	s, err := server.New(ctx, with)
	if err != nil {
		return nil, err
	}
	s.Handle("GET /hello", a.hello)

	return s, nil
}

// start is called when your code begins for a person: when they open the app, or with ALWAYS_ON as soon as they signed in and after each restart.
// What it subscribes to goes on until they close the app, or with ALWAYS_ON for as long as they are signed in.
func (a *app) start(who *server.Person) {
	who.Subscribe(traderspost.TradingStream, traderspost.TradingSubscription())
	// Prices for a strategy of your own come the same way, from the data of TradersPost or of a broker account:
	//
	//	bars := traderspost.BarSubscription("1m", "AAPL")
	//	bars.Sources = []string{"traderspost"}
	//	who.Subscribe(traderspost.MarketStream, bars)
}

// happened gets all of it, in order: orders, positions and prices. who.Client is the SDK for the person.
func (a *app) happened(ctx context.Context, who *server.Person, message traderspost.StreamMessage) {
	a.alerts.happened(ctx, who, message)
}

// before is called before the client changes something, such as an order. Refuse it with server.Refuse, or change its Body.
func (a *app) before(_ context.Context, _ *server.Change) error {
	return nil
}

// hello is a call of your own.
func (a *app) hello(w http.ResponseWriter, _ *http.Request, who *server.Person) error {
	server.WriteJSON(w, http.StatusOK, map[string]string{"hello": who.Name})

	return nil
}

// Where a sign-in may go back to: the client of this app, in a browser on this computer and on a phone. The last is the `scheme` in its app.json.
const clientAddresses = "http://localhost/ http://127.0.0.1/ com.example.traderspostgoserver://signed-in"

type settings struct {
	host, port, database string
	server.Config
}

func fromEnvironment(arguments []string) settings {
	api := traderspost.DefaultBaseURL
	if slices.Contains(arguments, "--demo") {
		// The pretend TradersPost server that `npm run demo` of the client starts.
		api = "http://127.0.0.1:8898"
	}
	port := cmp.Or(os.Getenv("PORT"), "8000")

	return settings{
		host: cmp.Or(os.Getenv("HOST"), "127.0.0.1"),
		port: port,
		// Without a database sign-ins are in memory, and gone when the server stops.
		database: os.Getenv("DATABASE_URL"),
		Config: server.Config{
			API:             cmp.Or(os.Getenv("TRADERSPOST_BASE_URL"), api),
			Address:         cmp.Or(os.Getenv("ADDRESS"), "http://127.0.0.1:"+port),
			ClientAddresses: strings.Fields(cmp.Or(os.Getenv("CLIENT_ADDRESSES"), clientAddresses)),
			Secret:          os.Getenv("SECRET"),
			AlwaysOn:        os.Getenv("ALWAYS_ON") == "true",
		},
	}
}
