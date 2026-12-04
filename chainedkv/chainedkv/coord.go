package chainedkv

import (
	"log"
	"net"
	"net/rpc"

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
	// clientListener      net.Listener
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
	rpc.Register(c)
	l, err := net.Listen("tcp", clientAPIListenAddr)
	if err != nil {
		return err
	}
	go rpc.Accept(l)
	return nil
}

// rpc implementation
func (c *Coord) ResolveHeadAddr(hoge int, addr *string) error {
	log.Println("accept connection")
	// TODO: 動的に取得できるようにする
	headAddr := "127.0.0.1:4324"
	*addr = headAddr
	return nil
}
