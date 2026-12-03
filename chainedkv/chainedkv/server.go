package chainedkv

import (
	"bytes"
	"encoding/gob"
	"log"
	"net"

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
		ClientID string
		Type     RequestType
		Key      string
		Value    string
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
	// coord side ip:port
	coordAddr string
	// local ip addr to use to connect to coord
	serverAddr string
	// local ip addr to connect to previous node(outgoing)
	serverServerAddr string
	// local ip addr to receive connection(incoming)
	serverListenAddr string
	// local ip addr to receive connection from kvslib
	clientListenAddr string
	tracer           *tracing.Tracer
	clientListener   net.Listener
	// clientごとにkervalueを持つ
	keyValue map[string]map[string]string
	opID     map[string]uint32
}

func NewServer() *Server {
	return &Server{
		keyValue: make(map[string]map[string]string),
		opID:     make(map[string]uint32),
	}
}

func (s *Server) Start(serverId uint8, coordAddr string, serverAddr string, serverServerAddr string, serverListenAddr string, clientListenAddr string, strace *tracing.Tracer) error {
	s.serverId = serverId
	s.coordAddr = coordAddr
	s.serverAddr = serverAddr
	s.serverServerAddr = serverServerAddr
	s.serverListenAddr = serverListenAddr
	s.tracer = strace

	// kvslibからの接続を待つ
	listener, err := net.Listen("tcp", clientListenAddr)
	if err != nil {
		return err
	}
	s.clientListener = listener
	log.Printf("server_%d start listen kvslib on %s\n", serverId, clientListenAddr)
	go func() {
		for {
			conn, err := s.clientListener.Accept()
			if err != nil {
				log.Fatal(err)
			}
			log.Printf("connection accepted: %s\n", conn.RemoteAddr().String())
			// requestごとにスレッドを作り対応する
			go s.handleClientConnection(conn)
		}
	}()
	return nil
}

func (s *Server) handleClientConnection(conn net.Conn) {
	var (
		buf     *bytes.Buffer = &bytes.Buffer{}
		decoder               = gob.NewDecoder(buf)
	)
	// requestの読み取り
	b := make([]byte, 1024)
	_, err := conn.Read(b)
	if err != nil {
		log.Fatal(err)
	}
	buf.Write(b)
	var req ServerRequest
	if err := decoder.Decode(&req); err != nil {
		log.Fatal(err)
	}
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}

	s.opID[req.ClientID] += 1

	buf.Reset()
	encoder := gob.NewEncoder(buf)
	if err := encoder.Encode(s.opID[req.ClientID]); err != nil {
		log.Fatal(err)
	}
	_, err = conn.Write(buf.Bytes())
	if err != nil {
		log.Fatal(err)
	}
	if req.Type == PutRequestType {
		// key-valueをメモリに保存してクライアントに完了通知を行う
		// 親のgorouineが終わる時点でおそらくconnectionも切れるので、引数として渡す
		go s.putKeyValueAndNotify(req.ClientID, req.Key, req.Value, conn)
	} else {
		go s.getKeyAndNotify(req.ClientID, req.Key, conn)
	}
}

func (s *Server) putKeyValueAndNotify(clientId string, key, value string, conn net.Conn) {
	defer conn.Close()
	// TODO: ロックの検討
	s.keyValue[clientId][key] = value

	buf := &bytes.Buffer{}
	encoder := gob.NewEncoder(buf)
	res := ResultStruct{
		OpId: s.opID[clientId],
		// tmp
		GId:    65536,
		Result: value,
	}
	if err := encoder.Encode(res); err != nil {
		log.Fatal(err)
	}
	_, err := conn.Write(buf.Bytes())
	if err != nil {
		log.Fatal(err)
	}
}

func (s *Server) getKeyAndNotify(clientId string, key string, conn net.Conn) {
	defer conn.Close()
	// TODO: ロックの検討
	buf := &bytes.Buffer{}
	encoder := gob.NewEncoder(buf)
	res := ResultStruct{
		OpId:   s.opID[clientId],
		GId:    128,
		Result: s.keyValue[clientId][key],
	}
	if err := encoder.Encode(res); err != nil {
		log.Fatal(err)
	}
	_, err := conn.Write(buf.Bytes())
	if err != nil {
		log.Fatal(err)
	}
}
