// The gate stands between the client of this app and TradersPost.
//
// To the client it looks like TradersPost: the same sign-in and the same calls, so the client only needs this address in place of the real one.
// But the tokens of TradersPost stay here. The client gets a token of this server, which opens nothing else. It is sent in a header and never in a
// cookie, so no other page can use it and there is nothing to forge.

package server

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

var (
	sentOn   = []string{"Accept", "Content-Type", "Idempotency-Key"}
	sentBack = []string{"Content-Type", "Retry-After", "X-Request-Id"}
)

const (
	requestTimeout = 30 * time.Second
	largestCall    = 1 << 20
	signInLasts    = 10 * time.Minute
	sessionLasts   = 30 * 24 * time.Hour
	// TradersPost deletes an app that nobody signed in to for 30 days.
	registeredLasts = 29 * 24 * time.Hour
	// A token that ends this soon is renewed first.
	renewBefore = time.Minute
	// A renewal is one call, a look in the store and a few tries to save, and no other process renews meanwhile.
	renewalLasts = requestTimeout + 4*storeWait
	// How long a process goes on with a sign-in that ended in another one.
	checkEvery = time.Minute
)

var errSignInEnded = &refused{http.StatusUnauthorized, "unauthorized", "The sign-in has ended. Sign in again."}

// registered is this server, as an app that TradersPost knows. Tokens are only renewed by the app they were given to.
type registered struct {
	ClientID string
	Metadata *traderspost.OAuthMetadata
	Ends     time.Time
}

// signIn is what is kept while the person is at TradersPost: what the client asked, and what this server asked for it.
type signIn struct {
	ClientAddress, ClientState, ClientChallenge string

	App                 registered
	State, CodeVerifier string
	Tokens              *tokens
}

// tokens are those of TradersPost. They leave this server only to TradersPost, and into the store only encrypted.
type tokens struct {
	Access, Refresh string
	Scopes          []traderspost.Scope
	Ends            time.Time
}

func tokensOf(set *traderspost.TokenSet) tokens {
	return tokens{set.AccessToken, set.RefreshToken, set.Scopes, set.ExpiresAt}
}

func (t tokens) expired() bool { return !t.Ends.IsZero() && time.Until(t.Ends) <= renewBefore }

// saved is a session as the store has it.
type saved struct {
	App    registered
	Tokens tokens
	Scopes []traderspost.Scope
	Ends   time.Time
}

// session is a device that is signed in, as this process knows it. The store has the truth.
type session struct {
	gate   *gate
	key    string
	oauth  *traderspost.OAuth
	ends   time.Time
	scopes []traderspost.Scope

	// joining is held while the person is looked up. A sign-in that is over joins nobody.
	joining sync.Mutex
	person  *Person
	over    bool

	// lock is for what follows.
	lock    sync.Mutex
	tokens  tokens
	checked time.Time
}

// The keys in the store.
func (s *session) at() string       { return "session/" + s.key }
func (s *session) personAt() string { return "person/" + s.key }

// gate knows the sign-ins. They are in the store, and what this process used is here too.
type gate struct {
	api, address, name string
	// The only addresses a sign-in goes back to: a scheme of the app or a page.
	clientAddresses []string
	http            *http.Client
	app             Config
	relay           *relay
	vault           *vault

	// registering is held while this server registers, so that it does so once.
	registering sync.Mutex
	// lock is for what follows, and never held during a call.
	lock     sync.Mutex
	sessions map[string]*session
}

func newGate(with Config) (*gate, error) {
	vault, err := newVault(with.Store, with.Secret)
	if err != nil {
		return nil, err
	}
	g := &gate{
		api:      strings.TrimRight(with.API, "/"),
		address:  strings.TrimRight(with.Address, "/"),
		name:     with.Name,
		http:     with.HTTPClient,
		app:      with,
		vault:    vault,
		sessions: map[string]*session{},
	}
	for _, address := range with.ClientAddresses {
		g.clientAddresses = append(g.clientAddresses, withoutPort(address))
	}

	return g, nil
}

// addRoutes adds the sign-in. The calls under /v1/ go to passOn before the mux sees them, and live data comes from the relay.
func (g *gate) addRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /.well-known/oauth-authorization-server", g.about)
	mux.HandleFunc("POST /oauth/register", g.register)
	mux.Handle("GET /oauth/authorize", handler(g.authorize))
	mux.Handle("GET /oauth/back", handler(g.back))
	mux.Handle("POST /oauth/token", handler(g.token))
	mux.Handle("POST /oauth/revoke", handler(g.revoke))
	mux.Handle("GET /stream/{endpoint}", handler(g.relay.connect))
}

// --- For calls of the app -------------------------------------------------------------------------------------------------------------

// whoIs is the person who sent the request. The error is a 401 when nobody is signed in, or the sign-in has ended.
func (g *gate) whoIs(r *http.Request) (*Person, error) {
	who, err := g.session(r)
	if err != nil {
		return nil, err
	}
	// Renewed here if needed, so that a sign-in that has ended is a 401 and not a failed call.
	if _, err := who.accessToken(r.Context()); err != nil {
		return nil, err
	}

	return g.relay.joined(r.Context(), who)
}

func (g *gate) clientOf(token traderspost.TokenProvider) (*traderspost.Client, error) {
	return traderspost.NewClient(traderspost.WithTokenProvider(token), traderspost.WithBaseURL(g.api), traderspost.WithHTTPClient(g.http))
}

// --- The sign-in, as the client sees it -----------------------------------------------------------------------------------------------

func (g *gate) about(w http.ResponseWriter, _ *http.Request) {
	at := g.address + "/oauth"
	writeJSON(w, http.StatusOK, map[string]any{
		"issuer":                                         g.address,
		"authorization_endpoint":                         at + "/authorize",
		"token_endpoint":                                 at + "/token",
		"registration_endpoint":                          at + "/register",
		"revocation_endpoint":                            at + "/revoke",
		"response_types_supported":                       []string{"code"},
		"grant_types_supported":                          []string{"authorization_code"},
		"code_challenge_methods_supported":               []string{"S256"},
		"token_endpoint_auth_methods_supported":          []string{"none"},
		"authorization_response_iss_parameter_supported": true,
	})
}

// register: there is one client, this app's own.
func (g *gate) register(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusCreated, map[string]string{"client_id": "client", "token_endpoint_auth_method": "none"})
}

// authorize sends the person on to TradersPost. The client proves with its challenge that it is the one that asked.
func (g *gate) authorize(w http.ResponseWriter, r *http.Request) error {
	asked := r.URL.Query()
	address := asked.Get("redirect_uri")
	if !slices.Contains(g.clientAddresses, withoutPort(address)) {
		return &refused{http.StatusBadRequest, "invalid_request", "This address is not one of the client of this app."}
	}
	if asked.Get("code_challenge_method") != "S256" || asked.Get("code_challenge") == "" {
		return &refused{http.StatusBadRequest, "invalid_request", "A sign-in needs a code challenge."}
	}
	known, err := g.registration(r.Context())
	if err != nil {
		return err
	}
	oauth, err := g.oauthOf(known)
	if err != nil {
		return err
	}
	wanted := strings.Fields(asked.Get("scope"))
	granted := slices.DeleteFunc(slices.Clone(g.app.Scopes), func(scope traderspost.Scope) bool {
		return !slices.Contains(wanted, string(scope))
	})
	if len(granted) == 0 {
		granted = []traderspost.Scope{traderspost.ScopeReadAccount}
	}
	ours, err := oauth.NewAuthorizationRequest(traderspost.AuthorizationParams{RedirectURI: g.address + "/oauth/back", Scopes: granted})
	if err != nil {
		return err
	}
	// In the store, as this server can fall asleep or the person can come back to another process.
	err = g.vault.save(r.Context(), "signin/"+hash(ours.State), signIn{
		ClientAddress:   address,
		ClientState:     asked.Get("state"),
		ClientChallenge: asked.Get("code_challenge"),
		App:             known,
		State:           ours.State,
		CodeVerifier:    ours.CodeVerifier,
	}, time.Now().Add(signInLasts))
	if err != nil {
		return err
	}
	http.Redirect(w, r, ours.URL, http.StatusFound)

	return nil
}

// back is where TradersPost sends the person. The tokens stay, and the client gets a code of this server.
func (g *gate) back(w http.ResponseWriter, r *http.Request) error {
	var one signIn
	found, err := g.vault.take(r.Context(), "signin/"+hash(r.URL.Query().Get("state")), &one)
	if err != nil {
		return err
	}
	if !found {
		return &refused{http.StatusBadRequest, "invalid_request", "This sign-in is over. Start it again."}
	}
	answer := url.Values{"state": {one.ClientState}, "iss": {g.address}}
	given, err := g.exchange(r, one)
	var no *traderspost.OAuthError
	switch {
	case err == nil:
		kept := tokensOf(given)
		one.Tokens = &kept
		code := rand.Text()
		answer.Set("code", code)
		if err := g.vault.save(r.Context(), "code/"+hash(code), one, time.Now().Add(signInLasts)); err != nil {
			return err
		}
		one.App.Ends = time.Now().Add(registeredLasts)
		if err := g.vault.save(r.Context(), g.registeredAt(), one.App, one.App.Ends); err != nil {
			return err
		}
	case errors.As(err, &no) && no.Code == "access_denied":
		answer.Set("error", "access_denied")
	default:
		answer.Set("error", "server_error")
	}
	mark := "?"
	if strings.Contains(one.ClientAddress, "?") {
		mark = "&"
	}
	http.Redirect(w, r, one.ClientAddress+mark+answer.Encode(), http.StatusFound)

	return nil
}

func (g *gate) exchange(r *http.Request, one signIn) (*traderspost.TokenSet, error) {
	at := g.address + "/oauth/back"
	code, err := traderspost.ParseCallback(at+"?"+r.URL.RawQuery, one.State, one.App.Metadata.Issuer)
	if err != nil {
		return nil, err
	}

	oauth, err := g.oauthOf(one.App)
	if err != nil {
		return nil, err
	}

	return oauth.Exchange(r.Context(), traderspost.ExchangeParams{Code: code, RedirectURI: at, CodeVerifier: one.CodeVerifier})
}

// token takes the code, once, for a token of this server.
func (g *gate) token(w http.ResponseWriter, r *http.Request) error {
	var one signIn
	found, err := g.vault.take(r.Context(), "code/"+hash(r.PostFormValue("code")), &one)
	if err != nil {
		return err
	}
	if !found || one.Tokens == nil || r.PostFormValue("redirect_uri") != one.ClientAddress ||
		subtle.ConstantTimeCompare([]byte(traderspost.CodeChallenge(r.PostFormValue("code_verifier"))), []byte(one.ClientChallenge)) != 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_grant"})

		return nil
	}
	token := rand.Text()
	made := saved{App: one.App, Tokens: *one.Tokens, Scopes: one.Tokens.Scopes, Ends: time.Now().Add(sessionLasts)}
	if err := g.vault.save(r.Context(), "session/"+hash(token), made, made.Ends); err != nil {
		return err
	}
	who, err := g.remember(hash(token), made)
	if err != nil {
		return err
	}
	if g.app.AlwaysOn {
		// Your own code starts at the sign-in, and not only when the client first asks for something.
		go func() {
			if _, err := g.relay.joined(g.relay.ctx, who); err != nil {
				log.Printf("Your own code does not run yet for somebody who signed in, and is tried again: %v", err)
			}
		}()
	}
	may := make([]string, len(made.Scopes))
	for i, scope := range made.Scopes {
		may[i] = string(scope)
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": token,
		"token_type":   "Bearer",
		"expires_in":   int(sessionLasts.Seconds()),
		"scope":        strings.Join(may, " "),
	})

	return nil
}

// revoke signs out: here, and at TradersPost.
func (g *gate) revoke(_ http.ResponseWriter, r *http.Request) error {
	ctx := context.WithoutCancel(r.Context())
	who, err := g.find(ctx, hash(r.PostFormValue("token")), false)
	if err != nil || who == nil {
		return err
	}
	back, err := g.vault.hold(ctx, "renew/"+who.key, renewalLasts)
	if err != nil {
		return err
	}
	defer back()
	// From the store, as another process may have renewed the tokens.
	var now saved
	found, err := g.vault.load(ctx, who.at(), &now)
	if err != nil {
		return err
	}
	g.forget(who)
	if !found {
		return nil
	}

	return who.oauth.Revoke(ctx, cmp.Or(now.Tokens.Refresh, now.Tokens.Access))
}

// forget ends a sign-in, here and in the store. The other processes find out within a minute.
func (g *gate) forget(who *session) {
	ctx, stop := context.WithTimeout(context.Background(), storeWait)
	defer stop()
	for _, key := range []string{who.at(), who.personAt()} {
		if _, err := g.vault.Delete(ctx, key); err != nil {
			log.Printf("A sign-in that is over is still in the store: %v", err)
		}
	}
	g.drop(who)
}

// drop ends a sign-in in this process.
func (g *gate) drop(who *session) {
	g.lock.Lock()
	if g.sessions[who.key] == who {
		delete(g.sessions, who.key)
	}
	g.lock.Unlock()
	g.relay.left(who)
}

// --- The calls ------------------------------------------------------------------------------------------------------------------------

// passOn sends an allowed call to TradersPost, once. It is never repeated: an order without an answer may have reached the broker.
func (g *gate) passOn(w http.ResponseWriter, r *http.Request) error {
	who, err := g.session(r)
	if err != nil {
		return err
	}
	// As it came: r.URL.Path is decoded.
	path, _, _ := strings.Cut(r.RequestURI, "?")
	if strings.Contains(strings.ToLower(path), "%2e") || !slices.ContainsFunc(g.app.Allowed, func(one Allow) bool {
		return one.Method == r.Method && one.Path.MatchString(path)
	}) {
		return &refused{http.StatusForbidden, "not_allowed_here", "The server of this app does not pass on this call."}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, largestCall))
	var large *http.MaxBytesError
	if errors.As(err, &large) {
		return &refused{http.StatusRequestEntityTooLarge, "too_large", "The call is too large."}
	}
	if err != nil {
		return &refused{http.StatusBadRequest, "invalid_request", "The call did not arrive whole."}
	}
	// Opening live data changes nothing, and is not for your own code.
	opening := r.Method == http.MethodPost && path == "/v1/streaming/sessions"
	var change *Change
	if r.Method != http.MethodGet && !opening && (g.app.Before != nil || g.app.After != nil) {
		person, err := g.relay.joined(r.Context(), who)
		if err != nil {
			return err
		}
		change = &Change{Person: person, Method: r.Method, Path: path, Body: body}
		if g.app.Before != nil {
			if err := g.app.Before(r.Context(), change); err != nil {
				return err
			}
			body = change.Body
		}
	}
	answer, content, err := g.send(r, who, body)
	var no *refused
	if errors.As(err, &no) {
		return no
	}
	if err != nil {
		return &refused{http.StatusGatewayTimeout, "no_answer", "TradersPost did not answer. The call may have arrived: look before you repeat it."}
	}
	if opening {
		if err := g.relay.session(w, r, who, answer, content); !errors.Is(err, errNotASession) {
			return err
		}
	}
	if change != nil && g.app.After != nil {
		change.Status, change.Answer = answer.StatusCode, content
		change.Person.guard(func() { g.app.After(context.WithoutCancel(r.Context()), change) })
	}
	w.Header()["Content-Type"] = nil // without one net/http would guess
	copyHeaders(w.Header(), answer.Header, sentBack)
	w.WriteHeader(answer.StatusCode)
	_, _ = w.Write(content) // it only fails when the client is gone

	return nil
}

func (g *gate) send(r *http.Request, who *session, body []byte) (*http.Response, []byte, error) {
	// A call that is on its way is not cut off when the client gives up.
	ctx := context.WithoutCancel(r.Context())
	token, err := who.accessToken(ctx)
	if err != nil {
		return nil, nil, err
	}
	request, err := http.NewRequestWithContext(ctx, r.Method, g.api+r.RequestURI, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	copyHeaders(request.Header, r.Header, sentOn)
	request.Header.Set("Authorization", "Bearer "+token)
	answer, err := g.http.Do(request)
	if err != nil {
		return nil, nil, err
	}
	defer answer.Body.Close()
	content, err := io.ReadAll(answer.Body)

	return answer, content, err
}

func (g *gate) session(r *http.Request) (*session, error) {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" {
		return nil, errNobody
	}
	who, err := g.find(r.Context(), hash(token), false)
	if err != nil {
		log.Printf("The store did not say who it is: %v", err)

		return nil, errNotReady
	}
	if who == nil {
		return nil, errNobody
	}

	return who, nil
}

var (
	errNobody = &refused{http.StatusUnauthorized, "unauthorized", "Sign in first."}
	// Not a 401, as the client would sign out. The call was not sent.
	errNotReady = &refused{http.StatusServiceUnavailable, "not_ready", "Nothing was sent. Try again in a moment."}
)

// find gives a sign-in by its key, or nil when there is none. What this process knows is compared with the store once a minute, or now.
func (g *gate) find(ctx context.Context, key string, now bool) (*session, error) {
	g.lock.Lock()
	who := g.sessions[key]
	g.lock.Unlock()
	if who != nil {
		if who.ends.Before(time.Now()) {
			g.drop(who)

			return nil, nil
		}
		who.lock.Lock()
		fresh := !now && time.Since(who.checked) < checkEvery
		who.lock.Unlock()
		if fresh {
			return who, nil
		}
	}
	var is saved
	found, err := g.vault.load(ctx, "session/"+key, &is)
	switch {
	case err != nil && who != nil:
		log.Printf("The store did not say whether a sign-in still counts, so it does: %v", err)

		return who, nil
	case err != nil:
		return nil, err
	case !found && who != nil:
		g.drop(who)

		return nil, nil
	case !found:
		return nil, nil
	case who == nil:
		return g.remember(key, is)
	}
	who.lock.Lock()
	who.checked = time.Now()
	who.lock.Unlock()

	return who, nil
}

// remember makes the one session of this process for a sign-in. Two would renew the same token.
func (g *gate) remember(key string, is saved) (*session, error) {
	oauth, err := g.oauthOf(is.App)
	if err != nil {
		return nil, err
	}
	g.lock.Lock()
	defer g.lock.Unlock()
	for _, one := range g.sessions {
		if one.ends.Before(time.Now()) {
			go g.drop(one) // it needs locks of its own
		}
	}
	if who := g.sessions[key]; who != nil {
		return who, nil
	}
	who := &session{gate: g, key: key, oauth: oauth, ends: is.Ends, scopes: is.Scopes, tokens: is.Tokens, checked: time.Now()}
	g.sessions[key] = who

	return who, nil
}

// accessToken is the token for TradersPost, renewed when it is about to end. The renewal goes on when the caller gives up. After a renewal
// the access token from before works until its own end, so another process can go on with it.
func (s *session) accessToken(ctx context.Context) (string, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if !s.tokens.expired() {
		return s.tokens.Access, nil
	}
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*renewalLasts)
	defer stop()
	vault := s.gate.vault
	back, err := vault.hold(ctx, "renew/"+s.key, renewalLasts)
	if err != nil {
		return "", err
	}
	defer back()
	var now saved
	found, err := vault.load(ctx, s.at(), &now)
	if err != nil {
		return "", err
	}
	if !found || now.Tokens.Refresh == "" && now.Tokens.expired() {
		return "", errSignInEnded
	}
	s.tokens = now.Tokens
	if !s.tokens.expired() {
		return s.tokens.Access, nil // another process renewed it
	}
	given, err := s.oauth.Refresh(ctx, traderspost.RefreshParams{RefreshToken: s.tokens.Refresh})
	var no *traderspost.OAuthError
	switch {
	case err == nil:
		s.tokens = tokensOf(given)
		now.Tokens = s.tokens
		s.save(ctx, now)

		return s.tokens.Access, nil
	case errors.As(err, &no) && no.Status >= 400 && no.Status < 500 && no.Status != http.StatusTooManyRequests:
		if _, failed := vault.Delete(ctx, s.at()); failed != nil {
			log.Printf("A sign-in that is over is still in the store: %v", failed)
		}

		return "", errSignInEnded
	}
	// It is tried again at the next call. When TradersPost did renew it and only the answer was lost, that ends the sign-in, which nobody could
	// have used any more. When it did not, such as while it was down, nobody is signed out.
	log.Printf("A token was not renewed, and is tried again: %v", err)

	return "", errNotReady
}

// save keeps the new tokens. Without it the sign-in ends with this process, so it tries more than once.
func (s *session) save(ctx context.Context, now saved) {
	for left := 2; ; left-- {
		err := s.gate.vault.save(ctx, s.at(), now, now.Ends)
		if err == nil {
			return
		}
		if left == 0 {
			log.Printf("New tokens were not saved, so somebody has to sign in again later: %v", err)

			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// registeredAt is where the store has this server as an app. It is another app when its address changes.
func (g *gate) registeredAt() string { return "app/" + hash(g.api+" "+g.address+" "+g.name) }

func (g *gate) oauthOf(app registered) (*traderspost.OAuth, error) {
	config := traderspost.OAuthConfig{BaseURL: g.api, HTTPClient: g.http, ClientID: app.ClientID}

	return traderspost.NewOAuth(config.WithMetadata(app.Metadata))
}

// registration makes this server known to TradersPost, at the first sign-in.
func (g *gate) registration(ctx context.Context) (registered, error) {
	g.registering.Lock()
	defer g.registering.Unlock()
	var known registered
	if found, err := g.vault.load(ctx, g.registeredAt(), &known); found || err != nil {
		return known, err
	}
	unknown, err := g.oauthOf(registered{})
	if err != nil {
		return known, err
	}
	metadata, err := unknown.Discover(ctx)
	if err != nil {
		return known, err
	}
	made, err := unknown.Register(ctx, traderspost.ClientRegistration{Name: g.name, RedirectURIs: []string{g.address + "/oauth/back"}})
	if err != nil {
		return known, err
	}
	known = registered{ClientID: made.ClientID, Metadata: metadata, Ends: time.Now().Add(registeredLasts)}

	return known, g.vault.save(ctx, g.registeredAt(), known, known.Ends)
}

// newHTTPClient sends a call once. net/http would send some again by itself when a connection that it kept turns out to be closed.
func newHTTPClient() *http.Client {
	// In HTTP/2 the server can ask for a call again, and net/http does so by itself.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)

	return &http.Client{
		Timeout: requestTimeout,
		Transport: once{&http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			Protocols:           protocols,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     30 * time.Second,
		}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// once takes away what net/http goes by when it sends a call again: that it is a GET without a body, or has an Idempotency-Key.
type once struct{ http.RoundTripper }

func (o once) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	if key, found := r.Header["Idempotency-Key"]; found {
		// It looks for this spelling only. On the wire they are the same.
		delete(r.Header, "Idempotency-Key")
		r.Header["idempotency-key"] = key
	}
	if r.Method == http.MethodGet {
		r.GetBody = nil
		if r.Body == nil || r.Body == http.NoBody {
			// Still an empty body, but one that net/http does not know. It finds out that it is empty and sends none.
			r.Body = struct{ io.ReadCloser }{http.NoBody}
		}
	}

	return o.RoundTripper.RoundTrip(r)
}

func copyHeaders(to, from http.Header, names []string) {
	for _, name := range names {
		if value := from.Get(name); value != "" {
			to.Set(name, value)
		}
	}
}

func hash(secret string) string {
	sum := sha256.Sum256([]byte(secret))

	return hex.EncodeToString(sum[:])
}

var here = regexp.MustCompile(`^(http://(?:localhost|127\.0\.0\.1))(?::[0-9]+)?/?$`)

// withoutPort: on this computer the port can change, so it does not count there.
func withoutPort(address string) string {
	if parts := here.FindStringSubmatch(address); parts != nil {
		return parts[1] + "/"
	}

	return address
}
