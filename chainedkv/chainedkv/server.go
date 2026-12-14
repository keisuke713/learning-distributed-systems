package chainedkv

import (
	"fmt"
	"learning-distributed-systems/chainedkv/util"
	fcheck "learning-distributed-systems/fchecker"
	"log"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"

	"github.com/DistributedClocks/tracing"
)

type ServerStart struct {
	ServerId uint8
}

type ServerJoining struct {
	ServerId uint8
}

type NextServerJoining struct {
	NextServerId uint8
}

type NewJoinedSuccessor struct {
	NextServerId uint8
}

type ServerJoined struct {
	ServerId uint8
}

type ServerFailRecvd struct {
	FailedServerId uint8
}

type NewFailoverSuccessor struct {
	NewNextServerId uint8
}

type NewFailoverPredecessor struct {
	NewPrevServerId uint8
}

type ServerFailHandled struct {
	FailedServerId uint8
}

type PutRecvd struct {
	ClientId string
	OpId     uint32
	Key      string
	Value    string
}

type PutOrdered struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
	Value    string
}

type PutFwd struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
	Value    string
}

type PutFwdRecvd struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
	Value    string
}

type PutResult struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
	Value    string
}

type GetRecvd struct {
	ClientId string
	OpId     uint32
	Key      string
}

type GetOrdered struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
}

type GetResult struct {
	ClientId string
	OpId     uint32
	GId      uint64
	Key      string
	Value    string
}

type ServerConfig struct {
	ServerId uint8
	// coord side ip:port
	CoordAddr string
	// local ip addr to use to connect to coord
	ServerAddr string
	// local ip addr to connect to previous node(outgoing)
	ServerServerAddr string
	// local ip addr to receive connection(incoming)
	ServerListenAddr string
	// local ip addr to receive connection from kvslib
	ClientListenAddr  string
	TracingServerAddr string
	Secret            []byte
	TracingIdentity   string
}

type (
	RequestType uint8

	ServerRequest struct {
		ClientID        string
		Key             string
		Value           string
		CallBackAddress string
	}

	ResultStruct struct {
		OpId   uint32
		GId    uint64
		Result string
	}

	ServerServerRequest struct {
		ServerId uint8
		ClientID string
		Key      string
		Value    string
		Opid     uint32
		Gid      uint64
	}

	ReconfigRequest struct {
		Server *JoinedServer
	}
)

const (
	GetRequestType = iota
	PutRequestType
)

type Server struct {
	serverId uint8
	// rpc client to dial coord
	coordClient *rpc.Client
	// local ip addr to use to connect to coord
	serverAddr string
	// local ip addr to connect to previous node(outgoing)
	serverServerAddr string
	// local ip addr to receive connection(incoming)
	serverListenAddr string
	// local ip addr to receive connection from kvslib
	clientListenAddr string
	tracer           *tracing.Tracer
	// クライアント(kvs)ごとdialするためのクライアント
	clientClient map[string]*rpc.Client
	// prevサーバーにdialするためのクライアント
	prevServerClient *rpc.Client
	// nextサーバーにdialするためのクライアント
	nextServerClient *rpc.Client
	// clientごとにkervalueを持つ
	keyValue map[string]map[string]string
	opID     map[string]uint32
	gid      atomic.Uint64

	prev *JoinedServer
	next *JoinedServer

	mu sync.Mutex

	// fcheck用、coordからハートビートを受け取る
	ackLocalAddr string
}

func NewServer() *Server {
	return &Server{
		keyValue:     make(map[string]map[string]string),
		opID:         make(map[string]uint32),
		clientClient: make(map[string]*rpc.Client),
	}
}

var hBeatRemteAddr = "127.0.0.1:65535"

func (s *Server) Start(serverId uint8, coordAddr string, serverAddr string, serverServerAddr string, serverListenAddr string, clientListenAddr string, strace *tracing.Tracer) error {
	s.serverId = serverId
	s.serverAddr = serverAddr
	s.serverServerAddr = serverServerAddr
	s.serverListenAddr = serverListenAddr
	s.tracer = strace

	// clientからのリクエストを待つ
	// TODO: xxxServerに改名
	clientServer := rpc.NewServer()
	clientServer.Register(s)
	l, err := net.Listen("tcp", clientListenAddr)
	if err != nil {
		return err
	}
	go clientServer.Accept(l)

	// 他のサーバーからのリクエストを待つ
	serverServer := rpc.NewServer()
	serverServer.Register(s)
	serverL, err := net.Listen("tcp", serverListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	go serverServer.Accept(serverL)

	// coordに対してリクエストを送る
	client, err := rpc.Dial("tcp", coordAddr)
	if err != nil {
		return err
	}
	s.coordClient = client
	// 新しくサーバーがジョインすることを通知
	s.ackLocalAddr = util.AssigLocalAddr()
	// テスト用にアドレスを固定
	if serverId == 1 {
		s.ackLocalAddr = hBeatRemteAddr
	}
	joiningServer := JoiningServer{
		s.serverId,
		clientListenAddr,
		s.serverListenAddr,
		s.ackLocalAddr,
	}
	var currentTail JoinedServer
	err = s.coordClient.Call("Coord.JoinNewServer", joiningServer, &currentTail)
	if err != nil {
		return err
	}
	s.prev = &currentTail
	log.Printf("current tail: %+v\n", currentTail)

	// 自分自身がheadでない場合既存tailに対して自分が新しいtailであることを伝える
	if currentTail.ID > 0 {
		s.initPrevServerClient()
		var hoge int
		err = s.prevServerClient.Call("Server.RegisterSuccessor", JoinedServer(joiningServer), &hoge)
		if err != nil {
			log.Fatal(err)
		}
	}

	// fcheckスタート
	fcheck.Start(fcheck.StartStruct{
		AckLocalIPAckLocalPort: s.ackLocalAddr,
	})

	log.Printf("server_%d start listen kvslib on %s\n", serverId, clientListenAddr)
	return nil
}

func (s *Server) Put(req ServerRequest, opId *uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("receive put request: %+v\n", req)
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}

	s.opID[req.ClientID] += 1
	*opId = s.opID[req.ClientID]
	// tail側のgidと同期を行う
	var (
		hoge int
		gid  uint64
	)
	err := s.coordClient.Call("Coord.ResolveGid", hoge, &gid)
	if err != nil {
		return err
	}
	gid++
	s.gid.Store(gid)

	go func(req ServerRequest, gid uint64) {
		s.keyValue[req.ClientID][req.Key] = req.Value
		// successor にputの内容を伝える
		serverReq := ServerServerRequest{
			ServerId: s.serverId,
			ClientID: req.ClientID,
			Key:      req.Key,
			Value:    req.Value,
			Opid:     s.opID[req.ClientID],
			Gid:      gid,
		}
		if s.nextServerClient != nil {
			var fuga uint32
			err := s.nextServerClient.Call("Server.ReceivePutRequest", serverReq, &fuga)
			if err != nil {
				log.Fatal(err)
			}
		}
		res := ResultStruct{
			OpId:   s.opID[req.ClientID],
			GId:    gid,
			Result: req.Value,
		}
		// RPCはrequest/responseが1:1のため追加でレスポンスを送ることができない
		client, err := s.getOrDialClient(req.ClientID, req.CallBackAddress)
		if err != nil {
			log.Fatal(err)
		}
		// TODO: hoge変える
		var hoge int
		err = client.Call("KVS.ReceiveResult", res, &hoge)
		if err != nil {
			log.Fatal("failed to call kvslib: ", err)
		}
		log.Printf("receive response: %d from kvslib\n", hoge)
	}(req, gid)

	return nil
}

func (s *Server) Get(req ServerRequest, opId *uint32) error {
	log.Printf("receive get request: %+v\n", req)
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}

	s.opID[req.ClientID] += 1
	*opId = s.opID[req.ClientID]
	// TODO: headからのリクエストを全て受け取ってからインクリメンタルする
	// ここで勝手にインクリメントするとtail以外のサーバーと整合性が取れなくなる
	s.gid.Add(1)
	gid := s.gid.Load()

	go func(req ServerRequest, gid uint64) {
		res := ResultStruct{
			OpId:   s.opID[req.ClientID],
			GId:    gid,
			Result: s.keyValue[req.ClientID][req.Key],
		}
		// 結果をサーバーからクライアントに送るためサーバーからDialする
		// RPCはrequest/responseが1:1のため追加でレスポンスを送ることができない
		client, err := s.getOrDialClient(req.ClientID, req.CallBackAddress)
		if err != nil {
			log.Fatal(err)
		}
		// TODO: hoge変える
		var hoge int
		err = client.Call("KVS.ReceiveResult", res, &hoge)
		if err != nil {
			log.Fatal("failed to call kvslib: ", err)
		}
		log.Printf("receive response: %d from kvslib\n", hoge)
	}(req, gid)

	return nil
}

// prev serverからputリクエストを受け取る
func (s *Server) ReceivePutRequest(req ServerServerRequest, res *uint32) error {
	log.Printf("server_%d receive put request: %+v from prev\n", s.serverId, req)
	if s.prev.ID != req.ServerId {
		log.Printf("server_%d is not prev server for server_%d\n", req.ServerId, s.serverId)
		return fmt.Errorf("expect server_%d, but got server_%d\n", s.prev.ID, req.ServerId)
	}
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}

	s.opID[req.ClientID] = req.Opid
	s.gid.Swap(req.Gid)

	s.keyValue[req.ClientID][req.Key] = req.Value
	if s.nextServerClient == nil {
		return nil
	}
	// tail以外のサーバーの場合次のサーバーにリクエストを送る
	var hoge uint32
	req.ServerId = s.serverId
	err := s.nextServerClient.Call("Server.ReceivePutRequest", req, &hoge)
	if err != nil {
		return nil
	}
	*res = hoge

	return nil
}

func (s *Server) getOrDialClient(clientID string, clientListenAddr string) (*rpc.Client, error) {
	if client, ok := s.clientClient[clientID]; ok {
		return client, nil
	}
	client, err := rpc.Dial("tcp", clientListenAddr)
	if err != nil {
		return nil, err
	}
	s.clientClient[clientID] = client

	return client, nil
}

func (s *Server) RegisterSuccessor(newServer JoinedServer, hoge *int) error {
	s.next = &newServer
	log.Printf("server_%d add %+v as successor\n", s.serverId, newServer)
	*hoge = 1

	s.initNextServerClient()
	return nil
}

func (s *Server) ResolveGid(hoge int, gid *uint64) error {
	log.Println("receive resolve gid request")
	*gid = s.gid.Load()
	return nil
}

func (s *Server) ReconfigPrevServer(req ReconfigRequest, hoge *int) error {
	log.Printf("replace prev server: %+v with %+v\n", s.prev, req.Server)
	s.prev = req.Server
	*hoge = 1

	s.initPrevServerClient()
	return nil
}

func (s *Server) ReconfigNextServer(req ReconfigRequest, hoge *int) error {
	log.Printf("replace next server: %+v with %+v\n", s.next, req.Server)
	s.next = req.Server
	*hoge = 1

	s.initNextServerClient()
	return nil
}

func (s *Server) initPrevServerClient() {
	if s.prev == nil {
		return
	}
	prevServerClient, err := rpc.Dial("tcp", s.prev.ServerListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	s.prevServerClient = prevServerClient
	log.Printf("prev server: %s\n", s.prev.ServerListenAddr)
}

func (s *Server) initNextServerClient() {
	if s.next == nil {
		return
	}
	nextServerClient, err := rpc.Dial("tcp", s.next.ServerListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	s.nextServerClient = nextServerClient
	log.Printf("next server: %s\n", s.next.ServerListenAddr)
}
