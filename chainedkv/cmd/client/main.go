package main

import (
	"learning-distributed-systems/chainedkv/chainedkv"
	"learning-distributed-systems/chainedkv/kvslib"
	"learning-distributed-systems/chainedkv/util"
	"log"
	"strconv"
	"time"

	"github.com/DistributedClocks/tracing"
)

func main() {
	var config chainedkv.ClientConfig
	err := util.ReadJSONConfig("config/client_config.json", &config)
	util.CheckErr(err, "Error reading client config: %v\n", err)

	tracer := tracing.NewTracer(tracing.TracerConfig{
		ServerAddress:  config.TracingServerAddr,
		TracerIdentity: config.TracingIdentity,
		Secret:         config.Secret,
	})

	serverIPPort := []string{"127.0.0.1:1236", "127.0.0.1:12366"}
	client := kvslib.NewKVS()
	clientID := "client01"
	notifCh, err := client.Start(tracer, clientID, config.CoordIPPort, config.LocalCoordIPPort, serverIPPort[0], config.LocalTailServerIPPort, config.ChCapacity)
	util.CheckErr(err, "Error starting kvslib: %v\n", err)
	for i := 0; i < 2; i++ {
		if i > 0 {
			time.Sleep(1 * time.Second)
		}
		go func(config chainedkv.ClientConfig, i int) {
			key := "key2" + strconv.Itoa(i)
			val := "value2" + strconv.Itoa(i)

			// Put a key-value pair
			op, err := client.Put(tracer, clientID, key, val)
			util.CheckErr(err, "Error putting value %v, opId: %v\b", err, op)

			log.Printf("put op: %+v, err: %+v, next get request\n", op, err)

			// Get a key's value
			op, err = client.Get(tracer, clientID, key)
			util.CheckErr(err, "Error getting value %v, opId: %v\b", err, op)
			log.Printf("get op: %+v, err: %+v, next\n", op, err)

			for j := 0; j < 2; j++ {
				result := <-notifCh
				log.Printf("receive result: %+v in %d\n", result, i)
			}
			// client.Stop()
		}(config, i)
	}
	// client.Stop()
	<-make(chan int)
}
