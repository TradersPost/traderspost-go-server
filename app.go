package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/TradersPost/traderspost-go-sdk"
)

// Where a sign-in may go back to: the client of this app, in a browser on this computer and on a phone. The last is the `scheme` in its app.json.
const clientAddresses = "http://localhost/ http://127.0.0.1/ com.example.traderspostgoserver://signed-in"

type settings struct {
	host, port string
	// api is the address of TradersPost, and address that of this server.
	api, address    string
	clientAddresses []string
}

func fromEnvironment(arguments []string) settings {
	api := traderspost.DefaultBaseURL
	if slices.Contains(arguments, "--demo") {
		// The pretend TradersPost server that `npm run demo` of the client starts.
		api = "http://127.0.0.1:8898"
	}
	port := cmp.Or(os.Getenv("PORT"), "8000")

	return settings{
		host:            cmp.Or(os.Getenv("HOST"), "127.0.0.1"),
		port:            port,
		api:             cmp.Or(os.Getenv("TRADERSPOST_BASE_URL"), api),
		address:         cmp.Or(os.Getenv("ADDRESS"), "http://127.0.0.1:"+port),
		clientAddresses: strings.Fields(cmp.Or(os.Getenv("CLIENT_ADDRESSES"), clientAddresses)),
	}
}

type app struct {
	gate *gate
}

// hello is a call of your own, made with the SDK for the person who is signed in. Your server starts here.
func (a *app) hello(w http.ResponseWriter, r *http.Request) error {
	client, err := a.gate.traderspost(r)
	if err != nil {
		return err
	}
	account, err := client.Account.Get(r.Context())
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]string{"hello": account.Name})

	return nil
}

func newApp(with settings, client *http.Client) http.Handler {
	a := &app{gate: newGate(with, "traderspost-go-server", client)}
	mux := http.NewServeMux()
	mux.Handle("GET /hello", handler(a.hello))
	a.gate.addRoutes(mux)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			handler(a.gate.passOn).ServeHTTP(w, r)

			return
		}
		if asked := r.URL.EscapedPath(); path.Clean(asked) != strings.TrimSuffix(asked, "/") && asked != "/" {
			http.NotFound(w, r)

			return
		}
		mux.ServeHTTP(w, r)
	})
}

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
