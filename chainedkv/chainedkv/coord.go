package chainedkv

import (
	"log"
	"net"

	"github.com/DistributedClocks/tracing"
)

// Actions to be recorded by coord (as part of ctrace, ktrace, and strace):

type CoordStart struct {
}

type ServerFail struct {
	ServerId uint8
}

type ServerFailHandledRecvd struct {
	FailedServerId   uint8
	AdjacentServerId uint8
}

type NewChain struct {
	Chain []uint8
}

type AllServersJoined struct {
}

type HeadReqRecvd struct {
	ClientId string
}

type HeadRes struct {
	ClientId string
	ServerId uint8
}

type TailReqRecvd struct {
	ClientId string
}

type TailRes struct {
	ClientId string
	ServerId uint8
}

type ServerJoiningRecvd struct {
	ServerId uint8
}

type ServerJoinedRecvd struct {
	ServerId uint8
}

type CoordConfig struct {
	ClientAPIListenAddr string
	ServerAPIListenAddr string
	LostMsgsThresh      uint8
	NumServers          uint8
	TracingServerAddr   string
	Secret              []byte
	TracingIdentity     string
}

type Coord struct {
	// clientが接続してくるip
	clientAPIListenAddr string
	// serverが接続してくるip
	serverAPIListenAddr string
	lostMsgsThresh      uint8
	numServers          uint8
	ctrace              *tracing.Tracer
	clientListener      net.Listener
}

func NewCoord() *Coord {
	return &Coord{}
}

func (c *Coord) Start(clientAPIListenAddr string, serverAPIListenAddr string, lostMsgsThresh uint8, numServers uint8, ctrace *tracing.Tracer) error {
	c.clientAPIListenAddr = clientAPIListenAddr
	c.serverAPIListenAddr = serverAPIListenAddr
	c.lostMsgsThresh = lostMsgsThresh
	c.numServers = numServers
	c.ctrace = ctrace

	// kvslibがdialできるように
	listener, err := net.Listen("tcp", clientAPIListenAddr)
	if err != nil {
		return err
	}
	log.Printf("coord start listen addr: %s for kvslib\n", clientAPIListenAddr)
	c.clientListener = listener
	go func() {
		for {
			conn, err := c.clientListener.Accept()
			if err != nil {
				log.Fatal(err)
			}
			log.Printf("accept connection: from %v\n", conn.RemoteAddr().String())
			go func(conn net.Conn) {
				// 同じ接続元からのリクエストについては同じconnectionで対応するためforループで動かす
				// clientからのリクエストではnet.DialTCP関数を使って接続元を固定しているため同じconnを使い続ける必要がある
				for {
					buf := make([]byte, 1024)
					_, err := conn.Read(buf)
					if err != nil {
						log.Fatal(err)
					}
					log.Printf("receive request: %s\n", string(buf))
					// Server1のClientListenAddr をベタがき
					// TODO: headを取得それか保持していてそのclietListenAddrを返すようにする
					conn.Write([]byte("127.0.0.1:4324"))
				}
			}(conn)
		}
	}()
	return nil
}
