// Package server is the server between the client of an app and TradersPost.
//
// To the client it looks like TradersPost, so the client uses the TradersPost SDK as always, with another address. The sign-in, the calls and the live data all
// go through it, and code of yours can stand in the way of a call, hear what happens and act on it, also when no client is there.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

// Config is what an app decides.
type Config struct {
	// Name is what people see when they allow the app.
	Name string
	// API is the address of TradersPost, and Address the public one of this server.
	API, Address string
	// ClientAddresses is where a sign-in may go back to.
	ClientAddresses []string
	// Allowed are the calls the client may make. Anything else is refused.
	Allowed []Allow
	// Scopes is what the client may ask for.
	Scopes []traderspost.Scope

	// Store keeps the sign-ins, so that they are still there after this server slept or started again, and shares them between processes.
	// Without one they are in memory, which is for your own computer.
	Store Store
	// Secret encrypts what goes into the store: 32 characters or more, and the same in every process. With another one people sign in again.
	Secret string

	// AlwaysOn keeps your own code running for everybody who is signed in, with no client connected. It needs a host that does not sleep.
	// Without it your own code runs while a client of the person is connected, and then this server holds nothing open and can sleep.
	AlwaysOn bool
	// Start is called when your own code begins for a person, before anything is heard: each time a client connects after there was none, and
	// with AlwaysOn at the sign-in and when a process starts. Call who.Subscribe in it. With more than one process it runs in one of them.
	Start func(who *Person)
	// Happened is called with what who.Subscribe asked for, one message after the other. For one person it is never called twice at a time.
	// Its ctx ends when your own code must stop for the person, as another process may go on with it.
	Happened func(ctx context.Context, who *Person, message traderspost.StreamMessage)
	// Before is called before the client changes something. It can change the body, or refuse the call with an error such as Refuse(...).
	Before func(ctx context.Context, change *Change) error
	// After is called when TradersPost answered.
	After func(ctx context.Context, change *Change)

	// HTTPClient sends the calls. Leave it out: the one that is made here never sends a call twice.
	HTTPClient *http.Client

	// Shorter in the tests.
	claimLasts, claimEvery time.Duration
}

// Allow is a call that the client may make.
type Allow struct {
	Method string
	Path   *regexp.Regexp
}

// Change is a call of the client that changes something.
type Change struct {
	Person       *Person
	Method, Path string
	Body         []byte
	// Status and Answer are what TradersPost answered.
	Status int
	Answer []byte
}

// Server answers the client. Add calls of your own with Handle.
type Server struct {
	gate *gate
	mux  *http.ServeMux
}

// New makes a server. Its live connections and your own code end with ctx. It connects to nothing before it is needed.
func New(ctx context.Context, with Config) (*Server, error) {
	if with.HTTPClient == nil {
		with.HTTPClient = newHTTPClient()
	}
	gate, err := newGate(with)
	if err != nil {
		return nil, err
	}
	s := &Server{gate: gate, mux: http.NewServeMux()}
	gate.relay = newRelay(ctx, gate)
	gate.addRoutes(s.mux)
	if with.AlwaysOn {
		gate.relay.working.Go(gate.relay.watch)
	}

	return s, nil
}

// Wait returns when your own code has stopped for everybody, after the ctx of New ended. Another process can then go on with it at once.
func (s *Server) Wait() { s.gate.relay.working.Wait() }

// Handle adds a call of your own, such as "GET /hello", for people who are signed in.
func (s *Server) Handle(pattern string, answer func(w http.ResponseWriter, r *http.Request, who *Person) error) {
	s.mux.Handle(pattern, handler(func(w http.ResponseWriter, r *http.Request) error {
		who, err := s.gate.whoIs(r)
		if err != nil {
			return err
		}

		return answer(w, r, who)
	}))
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Any page may ask, as only the client has a token. There are no cookies.
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Expose-Headers", "*")
	if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE")
		w.Header().Set("Access-Control-Allow-Headers", r.Header.Get("Access-Control-Request-Headers"))
		w.Header().Set("Access-Control-Max-Age", "600")
		w.WriteHeader(http.StatusNoContent)

		return
	}
	// The mux would tidy up a path such as /v1/a/../b and redirect to it. These calls are judged as they came, and never redirected.
	if strings.HasPrefix(r.RequestURI, "/v1/") {
		handler(s.gate.passOn).ServeHTTP(w, r)

		return
	}
	if asked := r.URL.EscapedPath(); path.Clean(asked) != strings.TrimSuffix(asked, "/") && asked != "/" {
		http.NotFound(w, r)

		return
	}
	s.mux.ServeHTTP(w, r)
}

// Refuse is an answer that says no. The client gets it as an error of TradersPost.
func Refuse(status int, code, detail string) error { return &refused{status, code, detail} }

// WriteJSON answers with JSON.
func WriteJSON(w http.ResponseWriter, status int, body any) { writeJSON(w, status, body) }

// handler answers a request, or returns the error that says why not.
type handler func(w http.ResponseWriter, r *http.Request) error

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	err := h(w, r)
	if err == nil {
		return
	}
	var no *refused
	var failed *traderspost.Error
	var signIn *traderspost.OAuthError
	switch {
	case errors.As(err, &no):
	case errors.As(err, &failed), errors.As(err, &signIn):
		// TradersPost refused a call of your own, or did not answer.
		no = &refused{http.StatusBadGateway, "traderspost_failed", "TradersPost did not do this."}
		if failed != nil && failed.StatusCode >= 400 {
			no.status = failed.StatusCode
		}
	default:
		log.Printf("A request failed: %v", err)
		no = &refused{http.StatusInternalServerError, "failed", "This did not work."}
	}
	no.write(w)
}

// refused is an answer that says no, as TradersPost writes it.
type refused struct {
	status       int
	code, detail string
}

func (no *refused) Error() string { return no.detail }

func (no *refused) write(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/problem+json")
	writeJSON(w, no.status, struct {
		Type   string `json:"type"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Code   string `json:"code"`
		Detail string `json:"detail"`
	}{"about:blank", no.detail, no.status, no.code, no.detail})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // it only fails when the client is gone
}
