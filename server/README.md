# The server of your app

This package is a server that stands between your app and TradersPost. To the app it looks like TradersPost, so the app uses a
[TradersPost SDK](https://docs.traderspost.io) as always, with your address as its base URL. Your server holds the tokens and the live connections, decides
which calls the app may make, and runs your own code. You do not need it for an app that talks to TradersPost by itself.

```bash
go get github.com/TradersPost/traderspost-go-server/server
```

[`example/main.go`](example/main.go) is a whole server. [`tp new my-app --server go`](https://github.com/TradersPost/traderspost-cli) makes one with an app,
a database and tests.

- **It can sleep.** It connects to TradersPost when a device connects, and disconnects half a minute after the last one left. Then it holds nothing open, and
  the next device wakes it. With `AlwaysOn` your own code runs for everybody who is signed in, with no device connected and again after a restart. That needs
  a host that never sleeps.
- **You decide where sign-ins are kept.** Without a `Store` they are in memory and end with the process. Write the five functions of `server.Store` for your
  database, and set a `Secret` of 32 characters or more: what the store gets is encrypted with it.
- **More than one process can run,** behind any load balancer, with the same store and secret. One of them renews a token at a time, and your own code runs for a
  person in one of them. When that process dies, another goes on with it within two minutes.
- **`Before` sees every change before it is sent,** and can change it or refuse it. `After` gets the answer. A call is never sent twice.
- **`Happened` can hear a thing twice, and miss one.** After an interruption there is a new snapshot: compare it with what you knew, and look at the open orders
  before you send one.
- The devices of a person share one connection for each kind of data in a process, and with it the
  [limits of a connection](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

Everybody trades only in accounts of their own: never use the sign-in of one person for another.
