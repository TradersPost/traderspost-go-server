package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

const (
	serverAddress = "http://server.test"
	clientAddress = "com.example.app://signed-in"
	testAccount   = `{"id": "00000000-0000-4000-b000-000000000001", "name": "Test account", "status": "paid", "timezone": "America/New_York", "is_active": true}`
)

var allowed = []Allow{
	{"GET", regexp.MustCompile(`^/v1(/[A-Za-z0-9%][A-Za-z0-9._~:=!%-]*)+$`)},
	{"POST", regexp.MustCompile(`^/v1/streaming/sessions$`)},
}

var scopes = []traderspost.Scope{traderspost.ScopeReadAccount, traderspost.ScopeReadTrading, traderspost.ScopeWriteTradingPaper, traderspost.ScopeStreamMarket, traderspost.ScopeStreamTrading}

var verifier = strings.Repeat("v", 43)

type sent struct {
	*http.Request
	body string
}

// fakeTradersPost answers as TradersPost does. Each sign-in and each renewal gives new tokens, and a refresh token works once.
type fakeTradersPost struct {
	lock                 sync.Mutex
	calls                []sent
	count                int
	refreshTokens        map[string]bool
	lasts                int
	silent, busy, closed bool
	// lost takes a renewal, and loses the answer.
	lost bool
}

func (f *fakeTradersPost) RoundTrip(r *http.Request) (*http.Response, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	f.calls = append(f.calls, sent{r, string(body)})
	form, _ := url.ParseQuery(string(body))
	renewal := form.Get("grant_type") == "refresh_token"
	switch path := r.URL.Path; {
	case path == "/.well-known/oauth-authorization-server":
		at := "https://api.test"

		return answer(200, fmt.Sprintf(`{"issuer": %q, "authorization_endpoint": %q, "token_endpoint": %q, "registration_endpoint": %q, "revocation_endpoint": %q}`,
			at, at+"/oauth/authorize", at+"/oauth/token", at+"/oauth/register", at+"/oauth/revoke")), nil
	case path == "/oauth/register":
		return answer(201, `{"client_id": "tp-app"}`), nil
	case path == "/oauth/revoke":
		return answer(200, ""), nil
	case f.silent && (renewal || path != "/oauth/token"):
		return nil, errors.New("no answer")
	case renewal && f.busy:
		return answer(429, `{"error": "temporarily_unavailable"}`), nil
	case renewal && !f.refreshTokens[form.Get("refresh_token")]:
		return answer(400, `{"error": "invalid_grant"}`), nil
	case path == "/oauth/token":
		delete(f.refreshTokens, form.Get("refresh_token"))
		f.count++
		f.refreshTokens[fmt.Sprintf("refresh-%d", f.count)] = true
		if f.lost {
			return nil, errors.New("the answer was lost")
		}

		return answer(200, fmt.Sprintf(`{"access_token": "access-%d", "refresh_token": "refresh-%d", "expires_in": %d, "scope": "read:account"}`, f.count, f.count, f.lasts)), nil
	case f.closed:
		no := answer(401, `{"type": "about:blank", "title": "Unauthorized", "status": 401, "code": "unauthorized", "detail": "Over."}`)
		no.Header.Set("Content-Type", "application/problem+json")

		return no, nil
	case path == "/v1/account":
		return answer(200, testAccount), nil
	default:
		return answer(200, fmt.Sprintf(`{"asked": %q}`, r.URL.RequestURI())), nil
	}
}

func answer(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

func (f *fakeTradersPost) to(path string) []sent {
	f.lock.Lock()
	defer f.lock.Unlock()

	return slices.DeleteFunc(slices.Clone(f.calls), func(one sent) bool { return one.URL.Path != path })
}

// client is the client of this app, with the server it calls.
type client struct {
	*testing.T
	server http.Handler
	fake   *fakeTradersPost
}

func start(t *testing.T) client {
	return process(t, &fakeTradersPost{refreshTokens: map[string]bool{}, lasts: 3600}, nil, "")
}

// process is one process of the app. Those with the same store and secret share the sign-ins.
func process(t *testing.T, fake *fakeTradersPost, store Store, secret string) client {
	s, err := New(t.Context(), Config{
		Name: "test", API: "https://api.test", Address: serverAddress, ClientAddresses: []string{clientAddress, "http://localhost/"},
		Allowed: allowed, Scopes: scopes, HTTPClient: &http.Client{Transport: fake}, Store: store, Secret: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Handle("GET /hello", func(w http.ResponseWriter, r *http.Request, who *Person) error {
		account, err := who.Client.Account.Get(r.Context())
		if err != nil {
			return err
		}
		WriteJSON(w, http.StatusOK, map[string]string{"hello": account.Name})

		return nil
	})

	return client{t, s, fake}
}

func (c client) call(method, path, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Idempotency-Key", "one")
	if strings.HasPrefix(path, "/oauth/") {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	w := httptest.NewRecorder()
	c.server.ServeHTTP(w, r)

	return w
}

func (c client) status(want int, method, path, token string) {
	c.Helper()
	if got := c.call(method, path, token, ""); got.Code != want {
		c.Errorf("%s %s answered %d and not %d: %s", method, path, got.Code, want, got.Body)
	}
}

func (c client) ask(address, scope string) *httptest.ResponseRecorder {
	asked := url.Values{"redirect_uri": {address}, "state": {"mine"}, "scope": {scope}, "code_challenge": {traderspost.CodeChallenge(verifier)}, "code_challenge_method": {"S256"}}

	return c.call("GET", "/oauth/authorize?"+asked.Encode(), "", "")
}

func (c client) comeBack(name, value string) *httptest.ResponseRecorder {
	state := query(c, c.ask(clientAddress, "read:account")).Get("state")

	return c.call("GET", "/oauth/back?"+url.Values{"state": {state}, "iss": {"https://api.test"}, name: {value}}.Encode(), "", "")
}

func (c client) take(code, verifier string) *httptest.ResponseRecorder {
	return c.call("POST", "/oauth/token", "", url.Values{"code": {code}, "redirect_uri": {clientAddress}, "code_verifier": {verifier}}.Encode())
}

func (c client) signIn() string {
	var got struct {
		Token string `json:"access_token"`
	}
	taken := c.take(query(c, c.comeBack("code", "tp-code")).Get("code"), verifier)
	if err := json.Unmarshal(taken.Body.Bytes(), &got); err != nil || got.Token == "" {
		c.Fatalf("no token: %d %s", taken.Code, taken.Body)
	}

	return got.Token
}

func query(t client, answer *httptest.ResponseRecorder) url.Values {
	t.Helper()
	to, err := url.Parse(answer.Header().Get("Location"))
	if err != nil || answer.Code != http.StatusFound {
		t.Fatalf("not sent on: %d %s", answer.Code, answer.Body)
	}

	return to.Query()
}

func equal[T comparable](t testing.TB, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("got %v and not %v", got, want)
	}
}

func TestTheClientGetsATokenOfThisServerAndNeverOneOfTradersPost(t *testing.T) {
	c := start(t)
	back := c.comeBack("code", "tp-code")
	equal(c, strings.HasPrefix(back.Header().Get("Location"), clientAddress+"?"), true)
	equal(c, query(c, back).Get("state"), "mine")
	equal(c, query(c, back).Get("iss"), serverAddress)
	taken := c.take(query(c, back).Get("code"), verifier).Body.String()
	equal(c, strings.Contains(taken, "access-1") || strings.Contains(taken, "refresh"), false)

	token := c.signIn()
	equal(c, c.call("GET", "/v1/account", token, "").Body.String(), testAccount)
	equal(c, c.call("GET", "/hello", token, "").Body.String(), `{"hello":"Test account"}`+"\n")
	equal(c, len(c.fake.to("/v1/account")), 3) // once more to learn who it is
	for _, call := range c.fake.to("/v1/account") {
		equal(c, call.Header.Get("Authorization"), "Bearer access-2")
	}
}

func TestASignInOnlyGoesBackToTheClient(t *testing.T) {
	c := start(t)
	for _, address := range []string{"https://evil.test/", "com.example.app://other", "http://localhost.evil.test/", "http://localhost/x", ""} {
		equal(c, c.ask(address, "").Code, 400)
	}
	equal(c, c.ask("http://localhost:8081", "").Code, 302)
}

func TestItNeverAsksForRealMoney(t *testing.T) {
	c := start(t)
	equal(c, query(c, c.ask(clientAddress, "read:account write:trading:live write:trading:paper")).Get("scope"), "read:account write:trading:paper")
}

func TestACodeWorksOnceAndOnlyForWhoAsked(t *testing.T) {
	c := start(t)
	code := query(c, c.comeBack("code", "tp-code")).Get("code")
	equal(c, c.take(code, strings.Repeat("w", 43)).Body.String(), `{"error":"invalid_grant"}`+"\n")
	code = query(c, c.comeBack("code", "tp-code")).Get("code")
	equal(c, c.take(code, verifier).Code, 200)
	equal(c, c.take(code, verifier).Code, 400)
}

func TestThePersonCanSayNo(t *testing.T) {
	c := start(t)
	equal(c, query(c, c.comeBack("error", "access_denied")).Get("error"), "access_denied")
	c.status(400, "GET", "/oauth/back?state=invented&code=x", "")
}

func TestOnlyAllowedCallsArePassedOn(t *testing.T) {
	c := start(t)
	c.status(401, "GET", "/v1/account", "")
	c.status(401, "GET", "/hello", "invented")
	token := c.signIn()
	path := "/v1/connection-accounts/abc/positions/BTC%2FUSD?cursor=a%2Fb&limit=5"
	equal(c, c.call("GET", path, token, "").Body.String(), fmt.Sprintf(`{"asked": %q}`, path))
	before := len(c.fake.calls)
	c.status(403, "POST", "/v1/connection-accounts/abc/orders", token)
	c.status(403, "DELETE", "/v1/strategies/abc", token)
	for _, path := range []string{"/v1/%2e%2e/oauth/token", "/v1//evil", "/v1/../oauth/token", "/v1/a/../account"} {
		c.status(403, "GET", path, token)
	}
	c.status(404, "GET", "/oauth/../v1/account", token)
	equal(c, len(c.fake.calls), before)
}

func TestACallIsSentOnceEvenWithoutAnAnswer(t *testing.T) {
	before := allowed
	t.Cleanup(func() { allowed = before })
	allowed = []Allow{{"POST", regexp.MustCompile(`^/v1/orders$`)}}
	c := start(t)
	token := c.signIn()
	c.fake.silent = true
	answer := c.call("POST", "/v1/orders", token, `{"symbol": "AAPL"}`)
	equal(c, answer.Code, 504)
	equal(c, strings.Contains(answer.Body.String(), `"code":"no_answer"`), true)
	calls := c.fake.to("/v1/orders")
	equal(c, len(calls), 1)
	equal(c, calls[0].Header.Get("Idempotency-Key"), "one")
	equal(c, calls[0].body, `{"symbol": "AAPL"}`)
}

// net/http sends such a call again when the connection was used before.
func TestTheHTTPClientNeverSendsACallAgain(t *testing.T) {
	var lock sync.Mutex
	count := 0
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/first" {
			return
		}
		lock.Lock()
		defer lock.Unlock()
		count++
		panic(http.ErrAbortHandler) // closes the connection
	}))
	defer server.Close()
	for _, method := range []string{"GET", "POST"} {
		count = 0
		client := newHTTPClient()
		first, err := client.Get(server.URL + "/first")
		if err != nil {
			t.Fatal(err)
		}
		first.Body.Close()
		r, _ := http.NewRequest(method, server.URL, nil)
		r.Header.Set("Idempotency-Key", "one")
		if answer, err := client.Do(r); err == nil {
			answer.Body.Close()
			t.Errorf("%s got an answer", method)
		}
		lock.Lock()
		if count != 1 {
			t.Errorf("%s was sent %d times", method, count)
		}
		lock.Unlock()
	}
}

func TestCallsThatComeTogetherShareOneRenewal(t *testing.T) {
	c := start(t)
	c.fake.lasts = 30
	token := c.signIn()
	c.fake.lasts = 3600
	var together sync.WaitGroup
	for range 5 {
		together.Go(func() { c.status(200, "GET", "/v1/account", token) })
	}
	together.Wait()
	equal(c, len(c.fake.to("/oauth/token")), 2)
	for _, call := range c.fake.to("/v1/account") {
		equal(c, call.Header.Get("Authorization"), "Bearer access-2")
	}
}

func TestARenewalGoesOnWhenTheCallerGivesUp(t *testing.T) {
	c := start(t)
	c.fake.lasts = 30
	token := c.signIn()
	c.fake.lasts = 3600
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(gone, "GET", "/v1/account", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	c.server.ServeHTTP(httptest.NewRecorder(), r)
	c.status(200, "GET", "/v1/account", token)
	equal(c, len(c.fake.to("/oauth/token")), 2)
}

func TestNobodyIsSignedOutWhileTradersPostIsDown(t *testing.T) {
	c := start(t)
	c.fake.lasts = 30
	token := c.signIn()
	c.fake.silent = true
	c.status(503, "GET", "/v1/account", token)
	c.status(503, "GET", "/hello", token)
	equal(c, len(c.fake.to("/v1/account")), 0)
	c.fake.silent = false
	c.status(200, "GET", "/v1/account", token)
}

func TestASignInEndsWhenTheNewTokensWereLost(t *testing.T) {
	c := start(t)
	c.fake.lasts = 30
	token := c.signIn()
	c.fake.lost = true
	c.status(503, "GET", "/v1/account", token)
	c.fake.lost = false
	c.status(401, "GET", "/v1/account", token)
	c.status(401, "GET", "/hello", token)
	equal(c, len(c.fake.to("/oauth/token")), 3)
}

func TestACallCanBeTooLarge(t *testing.T) {
	c := start(t)
	body := strings.Repeat("x", largestCall+1)
	equal(t, c.call("POST", "/v1/streaming/sessions", c.signIn(), body).Code, 413)
	equal(t, len(c.fake.to("/v1/streaming/sessions")), 0)
}

func TestARefusedRenewalIsA401(t *testing.T) {
	for _, path := range []string{"/hello", "/v1/account"} {
		c := start(t)
		c.fake.lasts = 30
		token := c.signIn()
		clear(c.fake.refreshTokens)
		c.status(401, "GET", path, token)
		equal(c, len(c.fake.to("/v1/account")), 0)
	}
}

func TestARefreshTokenThatWasNotSpentIsKept(t *testing.T) {
	c := start(t)
	c.fake.lasts = 30
	token := c.signIn()
	c.fake.busy = true
	c.status(503, "GET", "/v1/account", token)
	c.fake.busy = false
	c.status(200, "GET", "/v1/account", token)
}

func TestSigningOutEndsItAtTradersPostToo(t *testing.T) {
	c := start(t)
	token := c.signIn()
	equal(c, c.call("POST", "/oauth/revoke", "", url.Values{"token": {token}}.Encode()).Code, 200)
	equal(c, strings.Contains(c.fake.to("/oauth/revoke")[0].body, "refresh-1"), true)
	c.status(401, "GET", "/v1/account", token)
}

func TestWhatTradersPostRefusesIsRefusedHereToo(t *testing.T) {
	c := start(t)
	token := c.signIn()
	c.fake.closed = true
	for _, path := range []string{"/hello", "/v1/account"} {
		answer := c.call("GET", path, token, "")
		equal(c, answer.Code, 401)
		equal(c, answer.Header().Get("Content-Type"), "application/problem+json")
	}
}

func TestItRegistersAgainBeforeTradersPostForgetsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // its clock jumps
		c := start(t)
		c.signIn()
		token := c.signIn()
		equal(c, len(c.fake.to("/oauth/register")), 1)
		time.Sleep(registeredLasts + time.Second)
		c.signIn()
		c.signIn()
		equal(c, len(c.fake.to("/oauth/register")), 2)
		time.Sleep(sessionLasts - registeredLasts)
		c.status(401, "GET", "/v1/account", token)
	})
}
