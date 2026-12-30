package redis

import (
	_ "embed" // The scripts are files, so that an editor knows them as Lua.

	client "github.com/redis/go-redis/v9"
)

//go:embed publish.lua
var publishSource string

//go:embed receive.lua
var receiveSource string

//go:embed finish.lua
var finishSource string

//go:embed renew.lua
var renewSource string

//go:embed giveback.lua
var giveBackSource string

// scripts are the steps that the server runs as one. No other step runs in
// between, so the state of a destination is always whole.
type scripts struct {
	publish, receive, finish, renew, giveBack *client.Script
}

func newScripts() scripts {
	return scripts{
		publish:  client.NewScript(publishSource),
		receive:  client.NewScript(receiveSource),
		finish:   client.NewScript(finishSource),
		renew:    client.NewScript(renewSource),
		giveBack: client.NewScript(giveBackSource),
	}
}
