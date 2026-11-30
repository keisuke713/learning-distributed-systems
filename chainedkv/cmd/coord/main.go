package main

import (
	"learning-distributed-systems/chainedkv/chainedkv"
	"learning-distributed-systems/chainedkv/util"

	"github.com/DistributedClocks/tracing"
)

func main() {
	var config chainedkv.CoordConfig
	util.ReadJSONConfig("config/coord_config.json", &config)
	ctracer := tracing.NewTracer(tracing.TracerConfig{
		ServerAddress:  config.TracingServerAddr,
		TracerIdentity: config.TracingIdentity,
		Secret:         config.Secret,
	})
	coord := chainedkv.NewCoord()
	coord.Start(config.ClientAPIListenAddr, config.ServerAPIListenAddr, config.LostMsgsThresh, config.NumServers, ctracer)
}
