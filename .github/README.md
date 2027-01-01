# traderspost-go-server

**The server of a trading app on [TradersPost](https://traderspost.io), in Go.** Your app talks to your server, and your server holds the connection to
TradersPost. Alerts, strategies and risk rules of yours run there. This repository has two things:

- **[`server/`](../server): the package.** It has the sign-in, the calls, the live data, the encryption and what several processes need to share the work. Your
  server gets fixes to it as an update: `go get github.com/TradersPost/traderspost-go-server/server@latest`.
- **The rest: the starter app** that uses it. It is yours to change. [`tp new my-app --server go`](https://github.com/TradersPost/traderspost-cli) copies it
  into a new app, without the package. Its guide is the [README](../README.md).

## Work on this repository

`go.work` makes the starter app use the package as it is here.

```bash
go vet ./... && go test ./...
(cd server && go vet ./... && go test -race ./...)
```

A version of the package is a tag such as `server/v0.1.0`. A version of the starter app is a release such as `v0.2.0`, and `go.mod` names the package it uses.

## License

[Apache 2.0](../LICENSE)
