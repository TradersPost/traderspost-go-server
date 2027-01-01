// The gate stands between the client of this app and TradersPost.
//
// To the client it looks like TradersPost: the same sign-in and the same calls, so the client only needs this address in place of the real one.
// But the tokens of TradersPost stay here. The client gets a token of this server, which opens nothing else. It is sent in a header and never in a
// cookie, so no other page can use it and there is nothing to forge.

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"maps"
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
	signInLasts    = 10 * time.Minute
	sessionLasts   = 30 * 24 * time.Hour
	// TradersPost deletes an app that nobody signed in to for 30 days.
	registeredLasts = 29 * 24 * time.Hour
	// A token that ends this soon is renewed first.
	renewBefore = time.Minute
)

var errSignInEnded = &refused{http.StatusUnauthorized, "unauthorized", "The sign-in has ended. Sign in again."}

// registered is this server, as an app that TradersPost knows. Tokens are only renewed by the app they were given to.
type registered struct {
	oauth  *traderspost.OAuth
	issuer string
	ends   time.Time
}

// signIn is what is kept while the person is at TradersPost: what the client asked, and what this server asked for it.
type signIn struct {
	clientAddress, clientState, clientChallenge string

	traderspost         *registered
	state, codeVerifier string
	tokens              *traderspost.TokenSet
	ends                time.Time
}

// session is a device that is signed in. The lock is for the tokens.
type session struct {
	oauth  *traderspost.OAuth
	ends   time.Time
	scopes []traderspost.Scope

	// joining is held while the person is looked up. A sign-in that is over joins nobody.
	joining sync.Mutex
	person  *Person
	over    bool

	lock   sync.Mutex
	tokens traderspost.TokenSet
}

// gate keeps everything in memory: after a restart people sign in again. To keep it, use a store that encrypts it, and one lock for all processes.
type gate struct {
	api, address, name string
	// The only addresses a sign-in goes back to: a scheme of the app or a page.
	clientAddresses []string
	http            *http.Client
	app             Config
	relay           *relay

	// registering is held while this server registers, so that it does so once.
	registering sync.Mutex
	// lock is for what follows, and never held during a call.
	lock       sync.Mutex
	signIns    map[string]*signIn
	sessions   map[string]*session
	registered *registered
}

func newGate(with Config) *gate {
	g := &gate{
		api:      strings.TrimRight(with.API, "/"),
		address:  strings.TrimRight(with.Address, "/"),
		name:     with.Name,
		http:     with.HTTPClient,
		app:      with,
		signIns:  map[string]*signIn{},
		sessions: map[string]*session{},
	}
	for _, address := range with.ClientAddresses {
		g.clientAddresses = append(g.clientAddresses, withoutPort(address))
	}

	return g
}

// addRoutes adds the sign-in. The calls under /v1/ go to passOn before the mux sees them, and live data comes from the relay.
func (g *gate) addRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /.well-known/oauth-authorization-server", g.about)
	mux.HandleFunc("POST /oauth/register", g.register)
	mux.Handle("GET /oauth/authorize", handler(g.authorize))
	mux.Handle("GET /oauth/back", handler(g.back))
	mux.HandleFunc("POST /oauth/token", g.token)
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
	wanted := strings.Fields(asked.Get("scope"))
	granted := slices.DeleteFunc(slices.Clone(g.app.Scopes), func(scope traderspost.Scope) bool {
		return !slices.Contains(wanted, string(scope))
	})
	if len(granted) == 0 {
		granted = []traderspost.Scope{traderspost.ScopeReadAccount}
	}
	ours, err := known.oauth.NewAuthorizationRequest(traderspost.AuthorizationParams{RedirectURI: g.address + "/oauth/back", Scopes: granted})
	if err != nil {
		return err
	}
	g.keep(ours.State, &signIn{
		clientAddress:   address,
		clientState:     asked.Get("state"),
		clientChallenge: asked.Get("code_challenge"),
		traderspost:     known,
		state:           ours.State,
		codeVerifier:    ours.CodeVerifier,
		ends:            time.Now().Add(signInLasts),
	})
	http.Redirect(w, r, ours.URL, http.StatusFound)

	return nil
}

// back is where TradersPost sends the person. The tokens stay, and the client gets a code of this server.
func (g *gate) back(w http.ResponseWriter, r *http.Request) error {
	one := g.take(r.URL.Query().Get("state"))
	if one == nil {
		return &refused{http.StatusBadRequest, "invalid_request", "This sign-in is over. Start it again."}
	}
	answer := url.Values{"state": {one.clientState}, "iss": {g.address}}
	tokens, err := g.exchange(r, one)
	var no *traderspost.OAuthError
	switch {
	case err == nil:
		one.tokens = tokens
		code := rand.Text()
		answer.Set("code", code)
		g.keep(hash(code), one)
		g.lock.Lock()
		one.traderspost.ends = time.Now().Add(registeredLasts)
		g.lock.Unlock()
	case errors.As(err, &no) && no.Code == "access_denied":
		answer.Set("error", "access_denied")
	default:
		answer.Set("error", "server_error")
	}
	mark := "?"
	if strings.Contains(one.clientAddress, "?") {
		mark = "&"
	}
	http.Redirect(w, r, one.clientAddress+mark+answer.Encode(), http.StatusFound)

	return nil
}

func (g *gate) exchange(r *http.Request, one *signIn) (*traderspost.TokenSet, error) {
	at := g.address + "/oauth/back"
	code, err := traderspost.ParseCallback(at+"?"+r.URL.RawQuery, one.state, one.traderspost.issuer)
	if err != nil {
		return nil, err
	}

	return one.traderspost.oauth.Exchange(r.Context(), traderspost.ExchangeParams{Code: code, RedirectURI: at, CodeVerifier: one.codeVerifier})
}

// token takes the code, once, for a token of this server.
func (g *gate) token(w http.ResponseWriter, r *http.Request) {
	one := g.take(hash(r.PostFormValue("code")))
	if one == nil || one.tokens == nil || r.PostFormValue("redirect_uri") != one.clientAddress ||
		subtle.ConstantTimeCompare([]byte(traderspost.CodeChallenge(r.PostFormValue("code_verifier"))), []byte(one.clientChallenge)) != 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_grant"})

		return
	}
	token := rand.Text()
	who := &session{oauth: one.traderspost.oauth, tokens: *one.tokens, scopes: one.tokens.Scopes, ends: time.Now().Add(sessionLasts)}
	g.lock.Lock()
	g.sessions[hash(token)] = who
	g.lock.Unlock()
	if g.app.SignedIn != nil {
		// Your own code starts at the sign-in, and not only when the client first asks for something.
		go func() {
			if _, err := g.relay.joined(g.relay.ctx, who); err != nil {
				log.Printf("Nothing runs yet for somebody who signed in: %v", err)
			}
		}()
	}
	may := make([]string, len(one.tokens.Scopes))
	for i, scope := range one.tokens.Scopes {
		may[i] = string(scope)
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": token,
		"token_type":   "Bearer",
		"expires_in":   int(sessionLasts.Seconds()),
		"scope":        strings.Join(may, " "),
	})
}

// revoke signs out: here, and at TradersPost.
func (g *gate) revoke(_ http.ResponseWriter, r *http.Request) error {
	key := hash(r.PostFormValue("token"))
	g.lock.Lock()
	who := g.sessions[key]
	delete(g.sessions, key)
	g.lock.Unlock()
	if who == nil {
		return nil
	}
	g.relay.left(who)
	who.lock.Lock()
	defer who.lock.Unlock()
	token := who.tokens.RefreshToken
	if token == "" {
		token = who.tokens.AccessToken
	}

	return who.oauth.Revoke(context.WithoutCancel(r.Context()), token)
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
	body, err := io.ReadAll(r.Body)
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
	g.lock.Lock()
	who := g.sessions[hash(token)]
	g.lock.Unlock()
	if !strings.EqualFold(scheme, "Bearer") || who == nil || who.ends.Before(time.Now()) {
		return nil, &refused{http.StatusUnauthorized, "unauthorized", "Sign in first."}
	}

	return who, nil
}

// accessToken is the token for TradersPost, renewed when it is about to end. The renewal goes on when the caller gives up.
func (s *session) accessToken(ctx context.Context) (string, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if !s.tokens.Expired(renewBefore) {
		return s.tokens.AccessToken, nil
	}
	refreshToken := s.tokens.RefreshToken
	if refreshToken == "" {
		return "", errSignInEnded
	}
	// Gone before it is sent: sending one twice ends the whole sign-in.
	s.tokens.RefreshToken = ""
	tokens, err := s.oauth.Refresh(context.WithoutCancel(ctx), traderspost.RefreshParams{RefreshToken: refreshToken})
	var no *traderspost.OAuthError
	switch {
	case err == nil:
		s.tokens = *tokens

		return tokens.AccessToken, nil
	case !errors.As(err, &no):
		return "", err
	case no.Status == http.StatusTooManyRequests:
		s.tokens.RefreshToken = refreshToken // it was refused before it was spent

		return "", err
	default:
		return "", errSignInEnded
	}
}

// registration makes this server known to TradersPost, at the first sign-in.
func (g *gate) registration(ctx context.Context) (*registered, error) {
	g.registering.Lock()
	defer g.registering.Unlock()
	g.lock.Lock()
	known := g.registered
	fresh := known != nil && time.Now().Before(known.ends)
	g.lock.Unlock()
	if fresh {
		return known, nil
	}
	config := traderspost.OAuthConfig{BaseURL: g.api, HTTPClient: g.http}
	unknown, err := traderspost.NewOAuth(config)
	if err != nil {
		return nil, err
	}
	metadata, err := unknown.Discover(ctx)
	if err != nil {
		return nil, err
	}
	made, err := unknown.Register(ctx, traderspost.ClientRegistration{Name: g.name, RedirectURIs: []string{g.address + "/oauth/back"}})
	if err != nil {
		return nil, err
	}
	config.ClientID = made.ClientID
	oauth, err := traderspost.NewOAuth(config.WithMetadata(metadata))
	if err != nil {
		return nil, err
	}
	known = &registered{oauth: oauth, issuer: metadata.Issuer, ends: time.Now().Add(registeredLasts)}
	g.lock.Lock()
	g.registered = known
	g.lock.Unlock()

	return known, nil
}

// keep adds a sign-in, and forgets the old ones and the old sessions.
func (g *gate) keep(key string, one *signIn) {
	g.lock.Lock()
	defer g.lock.Unlock()
	now := time.Now()
	maps.DeleteFunc(g.signIns, func(_ string, one *signIn) bool { return one.ends.Before(now) })
	maps.DeleteFunc(g.sessions, func(_ string, one *session) bool {
		if one.ends.Before(now) {
			go g.relay.left(one) // it needs locks of its own

			return true
		}

		return false
	})
	g.signIns[key] = one
}

// take gives a sign-in once, and nil when there is none or it is too old.
func (g *gate) take(key string) *signIn {
	g.lock.Lock()
	defer g.lock.Unlock()
	one := g.signIns[key]
	delete(g.signIns, key)
	if one == nil || one.ends.Before(time.Now()) {
		return nil
	}

	return one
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
