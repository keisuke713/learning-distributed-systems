package main

import (
	"fmt"
	"learning-distributed-systems/chainedkv/chainedkv"
	"learning-distributed-systems/chainedkv/util"
	"time"

	"github.com/DistributedClocks/tracing"
)

func main() {
	for i := 1; i < 3; i++ {
		if i == 2 {
			time.Sleep(1 * time.Second)
		}
		go func(i int) {
			var config chainedkv.ServerConfig
			util.ReadJSONConfig(fmt.Sprintf("config/server%d_config.json", i), &config)
			stracer := tracing.NewTracer(tracing.TracerConfig{
				ServerAddress:  config.TracingServerAddr,
				TracerIdentity: config.TracingIdentity,
				Secret:         config.Secret,
			})
			server := chainedkv.NewServer()
			server.Start(config.ServerId, config.CoordAddr, config.ServerAddr, config.ServerServerAddr, config.ServerListenAddr, config.ClientListenAddr, stracer)

		}(i)
	}
	<-make(chan int)
}
