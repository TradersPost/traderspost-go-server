# traderspost-go-server

**The server of a trading app on [TradersPost](https://traderspost.io), in Go, for you and your AI coding agent to build on.** The app talks only to
this server. The server holds the connection to TradersPost, decides what the app may do, and runs your own code all day, also when no app is open.

It uses the [TradersPost Go SDK](https://github.com/TradersPost/traderspost-go-sdk).

## Start

You need [Go](https://go.dev/dl/) 1.26 or newer, and [Node](https://nodejs.org) 24 or newer for the app. With the [TradersPost command line](https://github.com/TradersPost/traderspost-cli):

```bash
tp new my-app --server go
```

It makes an app for iPhone, Android, the Mac and the browser in `client/`, and this server in `server/`. They already work together. In `server/`:

```bash
go mod download
go run . --demo
```

In `client/`, in a terminal of its own:

```bash
npm ci
npm run demo
```

The app opens in your browser, on invented accounts and prices. You need no TradersPost account for it. Choose "Sign in to TradersPost", then "Allow".

## How it works

To the client this server looks like TradersPost: the same sign-in and the same calls. So the client uses the TradersPost SDK as always, with another address.

- **The sign-in** goes from the client to this server, on to TradersPost, and back. The tokens of TradersPost stay here. The client gets a token of this server.
- **Calls** go through this server, which adds the token. It passes on only what `allowed` in [`app.go`](app.go) lists: everything that reads, and opening the live
  data. **Orders are refused until you add them.** A call is sent once and never repeated.
- **Live prices, orders and positions** go through it too. For each person who is signed in it holds one connection to TradersPost for each kind of data, and all
  of their devices share it. When it is lost the devices are disconnected as well, so that no app shows old prices as live, and all of them connect again.

## Your own code

It is in [`app.go`](app.go):

| Function | When it runs |
| -------- | ------------ |
| `signedIn` | Once for each person. Subscribe here to what your code needs: orders, positions, prices. It goes on when no app is open |
| `happened` | For each thing that happens, in order. `who.Client` is the TradersPost SDK for the person |
| `before` | Before the client changes something, such as an order. Refuse it or change it |
| `hello` | When the client calls `/hello`. Add calls of your own like it |

[`alerts.go`](alerts.go) is an example that tells of every fill, also one that happened during an interruption. It prints them: change `notify` to send them where
you want. Orders and positions are live at brokers that stream them. An account of TradersPost Paper has live prices only.

What is shared by all such servers is in [`server/`](server). You need not change it.

## Settings

| Variable | What it is |
| -------- | ---------- |
| `PORT` and `HOST` | Where it listens: 8000, and only on this computer |
| `ADDRESS` | Its public address, such as `https://api.example.com`. People come back to it from TradersPost |
| `CLIENT_ADDRESSES` | Where a sign-in may go back to, with spaces between: `https://app.example.com/ com.example.myapp://signed-in` |
| `TRADERSPOST_BASE_URL` | Another TradersPost server, such as a pretend one |

**The public API is not open to everyone yet.** Until it is, use the invented accounts. The [documentation](https://docs.traderspost.io) has the news.

## Before you give it to others

- Set `ADDRESS` and `CLIENT_ADDRESSES`, and put `ADDRESS` in `client/.env`. When you change `scheme` in the `app.json` of the client, change it in `CLIENT_ADDRESSES` too.
- Serve it over HTTPS, and limit how often one address may call it.
- Run it where it never sleeps. A host that stops it when nobody calls also stops your alerts and strategies.
- Who is signed in is kept in memory, by one process. **After a restart people sign in again, and nothing runs for them until they do.** To keep it, or to run
  more than one process, use a store that encrypts the tokens, and one lock for all.
- Everybody with a TradersPost account can sign in. Say in your code who may, if that is not what you want.

## License

[Apache 2.0](LICENSE)
