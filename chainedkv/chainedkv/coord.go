package chainedkv

import (
	"fmt"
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

	Head *JoinedServer
	Tail *JoinedServer

	// TODO: 全サーバーのprevとnextを管理する
}

type JoiningServer struct {
	ID               uint8
	ClientListenAddr string // clientからリクエストを受け取る時に使う
	ServerListenAddr string // server間で通信を行う際に使う
}

type JoinedServer JoiningServer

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
	clientListener := rpc.NewServer()
	clientListener.Register(c)
	clientL, err := net.Listen("tcp", clientAPIListenAddr)
	if err != nil {
		return err
	}
	go clientListener.Accept(clientL)

	// serverがdialできるように
	serverListener := rpc.NewServer()
	serverListener.Register(c)
	serverL, err := net.Listen("tcp", serverAPIListenAddr)
	if err != nil {
		return err
	}
	go serverListener.Accept(serverL)
	log.Println("coord start")
	return nil
}

// rpc implementation
func (c *Coord) ResolveHeadAddr(hoge int, addr *string) error {
	if c.Head == nil {
		return fmt.Errorf("head is nil")
	}
	*addr = c.Head.ClientListenAddr
	return nil
}

func (c *Coord) ResolveTailAddr(hoge int, addr *string) error {
	if c.Tail == nil {
		return fmt.Errorf("tail is nil")
	}
	*addr = c.Tail.ClientListenAddr
	return nil
}

func (c *Coord) JoinNewServer(joiningServer JoiningServer, tailServer *JoinedServer) error {
	// まだ1台もjoinしていない場合head,tail両方に設定する
	if c.Head == nil {
		log.Printf("head join: %+v\n", joiningServer)
		head := JoinedServer(joiningServer)
		c.Head = &head
		c.Tail = &head
		return nil
	}
	log.Printf("new servers join: %+v\n", joiningServer)
	currentTail := c.Tail
	// 更新前のtailを新しいtailに返す
	*tailServer = *currentTail
	// tailの更新
	newTail := JoinedServer(joiningServer)
	c.Tail = &newTail
	return nil
}
