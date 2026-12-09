package chainedkv

import (
	"log"
	"net"
	"net/rpc"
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
	// clientごとにkervalueを持つ
	keyValue map[string]map[string]string
	opID     map[string]uint32
	gid      atomic.Uint64

	prev *JoinedServer
	next *JoinedServer
}

func NewServer() *Server {
	return &Server{
		keyValue:     make(map[string]map[string]string),
		opID:         make(map[string]uint32),
		clientClient: make(map[string]*rpc.Client),
	}
}

func (s *Server) Start(serverId uint8, coordAddr string, serverAddr string, serverServerAddr string, serverListenAddr string, clientListenAddr string, strace *tracing.Tracer) error {
	s.serverId = serverId
	s.serverAddr = serverAddr
	s.serverServerAddr = serverServerAddr
	s.serverListenAddr = serverListenAddr
	s.tracer = strace

	// clientからのリクエストを待つ
	clientListener := rpc.NewServer()
	clientListener.Register(s)
	l, err := net.Listen("tcp", clientListenAddr)
	if err != nil {
		return err
	}
	go clientListener.Accept(l)

	// coordに対してリクエストを送る
	client, err := rpc.Dial("tcp", coordAddr)
	if err != nil {
		return err
	}
	s.coordClient = client
	joiningServer := JoiningServer{
		s.serverId,
		clientListenAddr,
		s.serverListenAddr,
	}
	var currentTail JoinedServer
	err = s.coordClient.Call("Coord.JoinNewServer", joiningServer, &currentTail)
	if err != nil {
		return err
	}
	s.prev = &currentTail

	log.Printf("server_%d start listen kvslib on %s\n", serverId, clientListenAddr)
	return nil
}

func (s *Server) Put(req ServerRequest, opId *uint32) error {
	log.Printf("receive put request: %+v\n", req)
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}

	s.opID[req.ClientID] += 1
	*opId = s.opID[req.ClientID]
	s.gid.Add(1)

	go func() {
		s.keyValue[req.ClientID][req.Key] = req.Value
		res := ResultStruct{
			OpId:   s.opID[req.ClientID],
			GId:    s.gid.Load(),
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
	}()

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
	s.gid.Add(1)

	go func(req ServerRequest) {
		res := ResultStruct{
			OpId:   s.opID[req.ClientID],
			GId:    s.gid.Load(),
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
	}(req)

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
