package chainedkv

import (
	"fmt"
	"learning-distributed-systems/chainedkv/util"
	fcheck "learning-distributed-systems/fchecker"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"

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

type LinkedServer struct {
	prev string
	next string
}

type Coord struct {
	// clientが接続してくるip
	clientAPIListenAddr string
	// serverが接続してくるip
	serverAPIListenAddr string
	lostMsgsThresh      uint8
	numServers          uint8
	ctrace              *tracing.Tracer

	Head *JoinedServer
	Tail *JoinedServer

	mu sync.Mutex

	// TODO: 全サーバーのprevとnextの接続先を管理する
	linkedServer map[uint8]LinkedServer

	// Addrとサーバーidを紐付ける
	serverHBeatAddr map[string]uint8
}

type JoiningServer struct {
	ID                           uint8
	ClientListenAddr             string // clientからリクエストを受け取る時に使う
	ServerListenAddr             string // server間で通信を行う際に使う
	HBeatRemoteIPHBeatRemotePort string // heartbeatの受け口
}

type JoinedServer JoiningServer

func NewCoord() *Coord {
	return &Coord{
		linkedServer: make(map[uint8]LinkedServer),
	}
}

func (c *Coord) Start(clientAPIListenAddr string, serverAPIListenAddr string, lostMsgsThresh uint8, numServers uint8, ctrace *tracing.Tracer) error {
	c.clientAPIListenAddr = clientAPIListenAddr
	c.serverAPIListenAddr = serverAPIListenAddr
	c.lostMsgsThresh = lostMsgsThresh
	c.numServers = numServers
	c.ctrace = ctrace

	// kvslibがdialできるように
	clientServer := rpc.NewServer()
	clientServer.Register(c)
	clientL, err := net.Listen("tcp", clientAPIListenAddr)
	if err != nil {
		return err
	}
	go clientServer.Accept(clientL)

	// serverがdialできるように
	serverServer := rpc.NewServer()
	serverServer.Register(c)
	serverL, err := net.Listen("tcp", serverAPIListenAddr)
	if err != nil {
		return err
	}
	go serverServer.Accept(serverL)

	c.serverHBeatAddr = make(map[string]uint8)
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
	c.mu.Lock()
	defer c.mu.Unlock()

	defer c.fcheckStart(joiningServer.HBeatRemoteIPHBeatRemotePort, joiningServer.ID)

	// まだ1台もjoinしていない場合head,tail両方に設定する
	if c.Head == nil {
		log.Printf("head join: %+v\n", joiningServer)
		c.linkedServer[joiningServer.ID] = LinkedServer{}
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

	// どのサーバーがどのサーバーと繋がっているかを管理
	currentTailServer := c.linkedServer[currentTail.ID]
	newTailServer := &LinkedServer{prev: currentTail.ServerListenAddr}
	currentTailServer.next = joiningServer.ServerListenAddr
	c.linkedServer[currentTail.ID] = currentTailServer
	c.linkedServer[joiningServer.ID] = *newTailServer
	log.Printf("new server join result: %+v\n", c.linkedServer)

	return nil
}

func (c *Coord) ResolveGid(hoge int, gid *uint64) error {
	// TODO: connectionをメンバ変数として持つ
	// その場合は現在のtailのアドレスと正しいかを比較する
	client, err := rpc.Dial("tcp", c.Tail.ClientListenAddr)
	if err != nil {
		return err
	}
	var ggid uint64
	err = client.Call("Server.ResolveGid", hoge, &ggid)
	if err != nil {
		return err
	}
	*gid = ggid
	return nil
}

// fcheckスタート
func (c *Coord) fcheckStart(hBeatRemoteAddr string, serverId uint8) {
	ackLocalAddr := util.AssigLocalAddr()
	hBeatLocalAddr := util.AssigLocalAddr()
	ch, err := fcheck.Start(fcheck.StartStruct{
		// サーバーごとに別々のaddrを用意しないとダメそう
		AckLocalIPAckLocalPort:       ackLocalAddr,
		EpochNonce:                   uint64(serverId),
		HBeatLocalIPHBeatLocalPort:   hBeatLocalAddr,
		HBeatRemoteIPHBeatRemotePort: hBeatRemoteAddr,
		LostMsgThresh:                3,
	})
	if err != nil {
		log.Fatal(err)
	}
	c.serverHBeatAddr[hBeatRemoteAddr] = serverId
	// どこでchを使うか
	go func() {
		for {
			select {
			case f := <-ch:
				s := c.serverHBeatAddr[f.UDPIpPort]
				log.Printf("Failure detected! server_%d\n", s)
				fcheck.Stop()
				// TODO:
				// 死んだノードをnextとして持つノードの更新
				// 死んだノードをprevとして持つノードの更新
			case <-time.After(120 * time.Second):
				log.Println("No failure detected within 20 seconds.")
			}
		}
	}()
	log.Printf("fcheck start: local %s, remote: %s\n", hBeatLocalAddr, hBeatRemoteAddr)
}
