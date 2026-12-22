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

type LinkedServer struct {
	s    *JoinedServer
	prev *JoinedServer
	next *JoinedServer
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
	log.Println("ResolveHeadAddr")
	if c.Head == nil {
		return fmt.Errorf("head is nil")
	}
	*addr = c.Head.ClientListenAddr
	return nil
}

func (c *Coord) ResolveTailAddr(hoge int, addr *string) error {
	log.Printf("current tail: %+v\n", c.Tail)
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
		joined := JoinedServer(joiningServer)
		c.linkedServer[joiningServer.ID] = LinkedServer{
			s: &joined,
		}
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
	joined := JoinedServer(joiningServer)
	newTailServer := &LinkedServer{
		s:    &joined,
		prev: currentTailServer.s,
	}
	currentTailServer.next = &joined
	c.linkedServer[currentTail.ID] = currentTailServer
	c.linkedServer[joiningServer.ID] = *newTailServer
	log.Printf("new server join result: %+v\n", c.linkedServer)

	return nil
}

func (c *Coord) ResolveHeadGid(hoge int, gid *uint64) error {
	// TODO: connectionをメンバ変数として持つ
	// その場合は現在のheadのアドレスと正しいかを比較する
	log.Printf("receive resolve head gid")
	client, err := rpc.Dial("tcp", c.Head.ClientListenAddr)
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

func (c *Coord) ResolveTailGid(hoge int, gid *uint64) error {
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

func (c *Coord) SyncID(ids IDSyncRes, hoge *int) error {
	// TODO: connectionをメンバ変数として持つ
	// その場合は現在のheadのアドレスと正しいかを比較する
	log.Printf("receive resolve head gid")
	client, err := rpc.Dial("tcp", c.Head.ClientListenAddr)
	if err != nil {
		return err
	}
	err = client.Call("Server.SyncID", ids, &hoge)
	if err != nil {
		return err
	}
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
	go func() {
		for {
			select {
			case f := <-ch:
				sid := c.serverHBeatAddr[f.UDPIpPort]
				log.Printf("Failure detected! server_%d\n", sid)
				// 現状はタイムアウトしたらライブラリ側で止まるのでStop()を呼ぶ必要はない
				// fcheck.Stop()
				deadServer := c.linkedServer[sid]
				// 死んだサーバーを監視下から外しprev・nextを繋ぐ
				delete(c.linkedServer, sid)
				prevServer := deadServer.prev
				nextServer := deadServer.next
				// 死んだサーバーがheadの場合prevServerは存在しないのでスキップ
				if prevServer != nil {
					// 死んだサーバーのprev.nextを死んだサーバーのnextに紐づける
					prevLinkedServer := c.linkedServer[prevServer.ID]
					prevLinkedServer.next = nextServer
					c.linkedServer[prevServer.ID] = prevLinkedServer
				} else {
					// prevServerが存在しない、つまりheadの時nextServerを新しいHeadに設定
					c.Head = nextServer
				}
				// 死んだサーバーがtailの場合nextServerは存在しないのでスキップ
				if nextServer != nil {
					// 死んだサーバーのnext.prevを死んだサーバーのprevに紐付ける
					nextLinkedServer := c.linkedServer[nextServer.ID]
					nextLinkedServer.prev = prevServer
					c.linkedServer[nextServer.ID] = nextLinkedServer
				} else {
					// nextServerが存在しない、つまりtailの時prevServerを新しいTailに設定
					c.Tail = prevServer
				}

				// 死んだノードをnextとして持つノードの更新
				if prevServer != nil {
					// ServerListenAddr を使って通知を行う、必要な情報は次のnext
					prevClient, err := rpc.Dial("tcp", prevServer.ServerListenAddr)
					if err != nil {
						log.Fatal(err)
					}

					var hoge int
					// 1 -> 2 -> 3 のサーバー群のうち2が死んだ時1に対して3がnextになると伝える
					err = prevClient.Call("Server.ReconfigNextServer", ReconfigRequest{nextServer}, &hoge)
					if err != nil {
						log.Fatal(err)
					}

				}
				if nextServer != nil {
					// 死んだノードをprevとして持つノードの更新
					nextClient, err := rpc.Dial("tcp", nextServer.ServerListenAddr)
					if err != nil {
						log.Fatal(err)
					}
					var hoge int
					// 1 -> 2 -> 3 のサーバー群のうち2が死んだ時3に対して1がprevになると伝える
					err = nextClient.Call("Server.ReconfigPrevServer", ReconfigRequest{prevServer}, &hoge)
					if err != nil {
						log.Fatal(err)
					}
				}

				// 新tailに対してpendingの整理
				if prevServer != nil && nextServer == nil {
					// ServerListenAddr を使って通知を行う、必要な情報は次のnext
					prevClient, err := rpc.Dial("tcp", prevServer.ServerListenAddr)
					if err != nil {
						log.Fatal(err)
					}

					var hoge int
					// pending(tail から返信が来ていないもの)のうちすでに自身が持っている内容のものを削除する
					err = prevClient.Call("Server.ReconfigSentRequest", "", &hoge)
					if err != nil {
						log.Fatal(err)
					}
				}

				log.Printf("reconfig server result: %+v\n", c.linkedServer)

				// middle serverが死んだ時のpendingの整理
				if prevServer != nil && nextServer != nil {
					// 死んだノードをprevとして持つノードの更新
					nextClient, err := rpc.Dial("tcp", nextServer.ServerListenAddr)
					if err != nil {
						log.Fatal(err)
					}
					var nextPending map[string]map[uint32]bool
					err = nextClient.Call("Server.Hist", 1, &nextPending)
					if err != nil {
						log.Fatal(err)
					}
					// ServerListenAddr を使って通知を行う、必要な情報は次のnext
					prevClient, err := rpc.Dial("tcp", prevServer.ServerListenAddr)
					if err != nil {
						log.Fatal(err)
					}
					var hoge int
					err = prevClient.Call("Server.ResolveUnsentRequest", nextPending, &hoge)
					if err != nil {
						log.Fatal(err)
					}
				}

				// kvslibに対して通知を送る、現在の実装はkvslibからリクエストを送るたびにcoordにheeaとtailを問い合わせているから
				// どのサーバーが死んだかは伝えないが、再送信が必要なので通知を行う
				// sorry coord_configに使えそうなのがなかったので一旦ベタ書き
				clientClient, err := rpc.Dial("tcp", "127.0.0.1:12355")
				if err != nil {
					log.Fatal(err)
				}
				var hoge int
				err = clientClient.Call("KVS.NotifyServerDead", "", &hoge)
				if err != nil {
					log.Fatal(err)
				}
			case <-time.After(120 * time.Second):
				log.Println("No failure detected within 20 seconds.")
			}
		}
	}()
	log.Printf("fcheck start: local %s, remote: %s\n", hBeatLocalAddr, hBeatRemoteAddr)
}
