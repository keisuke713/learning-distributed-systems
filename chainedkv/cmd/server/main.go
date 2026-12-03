package main

import (
	"learning-distributed-systems/chainedkv/chainedkv"
	"learning-distributed-systems/chainedkv/util"

	"github.com/DistributedClocks/tracing"
)

func main() {
	var config chainedkv.ServerConfig
	util.ReadJSONConfig("config/server1_config.json", &config)
	stracer := tracing.NewTracer(tracing.TracerConfig{
		ServerAddress:  config.TracingServerAddr,
		TracerIdentity: config.TracingIdentity,
		Secret:         config.Secret,
	})
	done := make(chan int)
	server := chainedkv.NewServer()
	server.Start(config.ServerId, config.CoordAddr, config.ServerAddr, config.ServerServerAddr, config.ServerListenAddr, config.ClientListenAddr, stracer)
	<-done
}
