package chainedkv

import (
	"context"
	"errors"
	"fmt"
	"learning-distributed-systems/chainedkv/util"
	fcheck "learning-distributed-systems/fchecker"
	"log"
	"net"
	"net/rpc"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
		ServerId        uint8
		ClientID        string
		Key             string
		Value           string
		Opid            uint32
		Gid             uint64
		CallBackAddress string
	}

	ReconfigRequest struct {
		Server *JoinedServer
	}

	IDSyncRes struct {
		Gid      uint64
		ClientId string
		Opid     uint32
	}
)

var ErrSuccessorDied = errors.New("successor died")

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
	opID             map[string]uint32
	gid              atomic.Uint64

	prev *JoinedServer
	next *JoinedServer

	mu sync.Mutex

	// fcheck用、coordからハートビートを受け取る
	ackLocalAddr string

	// 自身にはリクエストが来ているがtailがまだ処理していないリクエスト
	sent map[string]map[uint32]bool
	// 自身がすでに処理したリクエスト
	hist map[string]map[uint32]bool
	// clientごとにkervalueを持つ
	keyValue map[string]map[string]string
	// clientごとに実行中のputのキャンセルfuncを持つ
	cancel map[string]map[uint32]context.CancelCauseFunc
}

func NewServer() *Server {
	return &Server{
		keyValue:     make(map[string]map[string]string),
		opID:         make(map[string]uint32),
		clientClient: make(map[string]*rpc.Client),
		sent:         make(map[string]map[uint32]bool),
		hist:         make(map[string]map[uint32]bool),
		cancel:       make(map[string]map[uint32]context.CancelCauseFunc),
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
	clientServer := rpc.NewServer()
	clientServer.Register(s)
	l, err := net.Listen("tcp", clientListenAddr)
	if err != nil {
		return err
	}
	// putをhangさせてもgetリクエストは別goroutineだから動く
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
	// // テスト用にアドレスを固定
	// if serverId == 2 {
	// 	s.ackLocalAddr = hBeatRemteAddr
	// }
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

	log.Printf("server_%d start listen kvslib on %s, gid: %p\n", serverId, clientListenAddr, &s.gid)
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
	if _, ok := s.sent[req.ClientID]; !ok {
		s.sent[req.ClientID] = make(map[uint32]bool)
	}
	if _, ok := s.hist[req.ClientID]; !ok {
		s.hist[req.ClientID] = make(map[uint32]bool)
	}
	if _, ok := s.cancel[req.ClientID]; !ok {
		s.cancel[req.ClientID] = make(map[uint32]context.CancelCauseFunc)
	}

	s.gid.Add(1)
	s.opID[req.ClientID] += 1
	*opId = s.opID[req.ClientID]
	log.Printf("server_%d gid: %d opid: %d\n", s.serverId, s.gid.Load(), s.opID[req.ClientID])

	go s.putForward(req, s.gid.Load(), s.opID[req.ClientID])

	return nil
}

func (s *Server) putForward(req ServerRequest, gid uint64, opid uint32) {
	s.keyValue[req.ClientID][req.Key] = req.Value
	s.sent[req.ClientID][opid] = true
	s.hist[req.ClientID][opid] = true
	// 次のサーバーにリクエストを送る前に死ぬパターン(opid自体は返しているからeventually consistencyの対象)
	// server側で再処理できないからクライアント側で再送信してもらう
	// gidは新たに採番されるがtailまで処理が進んでいないからどっちみちtailはputが完了するまでgetはできない
	// 次のサーバーは新しいopidを採番していないのでクライアントが再度旧head.nextにput requestを送った場合は旧headが採番した結果と同じになる
	// headから送った文はすでにnextも取り込み済みのため
	// if s.serverId == 1 {
	// 	log.Printf("server_%d hang\n", s.serverId)
	// 	for {
	// 	}
	// }
	if s.nextServerClient != nil {
		// successor にputの内容を伝える
		serverReq := ServerServerRequest{
			ServerId:        s.serverId,
			ClientID:        req.ClientID,
			Key:             req.Key,
			Value:           req.Value,
			Opid:            s.opID[req.ClientID],
			Gid:             gid,
			CallBackAddress: req.CallBackAddress,
		}
		var fuga uint32
		ctx, cancel := context.WithCancelCause(context.TODO())
		call := s.nextServerClient.Go("Server.ReceivePutRequest", serverReq, &fuga, make(chan *rpc.Call, 1))
		s.cancel[req.ClientID][opid] = cancel
		log.Printf("set cancel func: server_%d, cancel map: %+v\n", s.serverId, s.cancel)
		// 次のサーバーに送ってから死ぬパターン(opid自体は返しているからeventually consistencyの対象)
		// 次のサーバーにも送られているからそのうちtailから値が返されるはず
		// 例えここで死んでも問題ないopidはすでに返しているし実際の値はtailから返される
		// ここで処理が止まるとmiddleは送信完了できずハングする可能性もあるが最終的にクライアントにレスポンスを返すところではないので影響なし
		// if s.serverId == 1 {
		// 	log.Printf("server_%d hang\n", s.serverId)
		// 	for {
		// 	}
		// }

		select {
		case <-ctx.Done():
			cause := context.Cause(ctx)
			// successorが死んだのが原因で処理が進まなかった場合はやり直す
			if strings.Contains(cause.Error(), ErrSuccessorDied.Error()) {
				log.Printf("server_%d re send put request forward, req: %+v\n", s.serverId, req)
				s.putForward(req, gid, opid)
				// caller:putforwardの方でもコールバックをクライアントに二重で送ってしまうためreturnする
				return
			}
		case c := <-call.Done:
			if c.Error != nil {
				log.Fatal(c.Error)
			}
		}
	}
	// tail->others を介してレスポンスが来たのでsentから削除
	delete(s.sent[req.ClientID], opid)
}

func (s *Server) Get(req ServerRequest, opId *uint32) error {
	// 複数getリクエストが同時に来たときにopidが正しく更新されない
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("server_%d receive get req: %+v\n", s.serverId, req)
	// headで処理したputをすでに処理し終わっていることを確認する
	var headGid uint64 = 0
	err := s.coordClient.Call("Coord.ResolveHeadGid", 1, &headGid)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("server_%d tail gid: %d, headGid: %d\n", s.serverId, s.gid.Load(), headGid)
	// case3:例えheadで採番した1がmiddleに来なくて死んでclientが再送してもtailのgetは止まったままになるはず(0のままだから)
	// そしてtailが新しいputを処理したときにhead,tailのgidが揃うので次に進める
	for s.gid.Load() < headGid {
		log.Printf("server_%d tail gid: %d, headGid: %d inside for \n", s.serverId, s.gid.Load(), headGid)
		time.Sleep(1 * time.Second)
		err := s.coordClient.Call("Coord.ResolveHeadGid", 1, &headGid)
		if err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("server_%d tail gid: %d, headGid: %d, keyvalue: %+v, opid: %d outside for loop \n", s.serverId, s.gid.Load(), headGid, s.keyValue[req.ClientID], s.opID[req.ClientID])
	log.Printf("server_%d receive get request: %+v\n", s.serverId, req)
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
		// opidを採番した後に止まることを再現
		// opidを採番して一度クライアントに返しておかないとクライアント側は再送信できない
		// if s.serverId == 3 && req.Key == "key21" {
		// 	log.Printf("server_%d hang: req: %+v\n", s.serverId, req)
		// 	for {
		// 	}
		// }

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
		// 実際にクライアントに結果を送信できた後で更新する
		// そうしないとhead側のidが実際より一つ大きいままでGetリクエストが進まない
		// 例えばputでお互い1になる、getがtailが1増やしてheadと同期した後死ぬ、get再送信
		// これだとheadが2でtailが1のままハングしてしまう
		// head側のidを更新しないと今後putリクエストが来たときにすでにget側で採番したidを使われてしまう
		err = s.coordClient.Call("Coord.SyncID", IDSyncRes{
			s.gid.Load(),
			req.ClientID,
			s.opID[req.ClientID],
		}, &hoge)
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("receive response: %d from kvslib\n", hoge)
	}(req, gid)

	return nil
}

// prev serverからputリクエストを受け取る
func (s *Server) ReceivePutRequest(req ServerServerRequest, res *uint64) error {
	log.Printf("server_%d receive put request: %+v from prev\n", s.serverId, req)
	// 2回目のPutリクエストでmiddleが停止するのを再現
	// 送信前なので後ほどhead->tailに再送信がされる
	// if s.serverId == 2 && req.Key == "key21" {
	// 	log.Printf("server_%d hang: req: %+v\n", s.serverId, req)
	// 	for {
	// 	}
	// }
	if s.prev.ID != req.ServerId {
		log.Printf("server_%d is not prev server for server_%d\n", req.ServerId, s.serverId)
		return fmt.Errorf("expect server_%d, but got server_%d\n", s.prev.ID, req.ServerId)
	}
	// まだ一度も値をputしていない場合mapを初期化する
	if _, ok := s.keyValue[req.ClientID]; !ok {
		s.keyValue[req.ClientID] = make(map[string]string)
	}
	if _, ok := s.sent[req.ClientID]; !ok {
		s.sent[req.ClientID] = make(map[uint32]bool)
	}
	if _, ok := s.hist[req.ClientID]; !ok {
		s.hist[req.ClientID] = make(map[uint32]bool)
	}
	if _, ok := s.cancel[req.ClientID]; !ok {
		s.cancel[req.ClientID] = make(map[uint32]context.CancelCauseFunc)
	}

	s.opID[req.ClientID] = req.Opid
	s.gid.Swap(req.Gid)

	s.keyValue[req.ClientID][req.Key] = req.Value
	s.hist[req.ClientID][req.Opid] = true
	if s.nextServerClient == nil {
		cres := ResultStruct{
			OpId:   s.opID[req.ClientID],
			GId:    req.Gid,
			Result: req.Value,
		}

		// RPCはrequest/responseが1:1のため追加でレスポンスを送ることができない
		client, err := s.getOrDialClient(req.ClientID, req.CallBackAddress)
		if err != nil {
			log.Fatal(err)
		}
		// TODO: hoge変える
		var hoge int
		err = client.Call("KVS.ReceiveResult", cres, &hoge)
		if err != nil {
			log.Fatal("failed to call kvslib: ", err)
		}
		log.Printf("receive response: %d from kvslib\n", hoge)
		// opIDを更新しておかないとGetでも同じ値が採番されてしまうのです。。。
		// すでにmiddle側は更新されているのでtailがここで死んでも問題なし(tailの内容はmiddleのサブセットだから)
		if s.serverId == 3 {
			log.Printf("server_%d hang tail\n", s.serverId)
			for {
			}
		}
		return nil
	}
	// tailでない時のみsentに追加する
	s.sent[req.ClientID][req.Opid] = true
	// tail以外のサーバーの場合次のサーバーにリクエストを送る
	var hoge uint64
	req.ServerId = s.serverId

	ctx, cancel := context.WithCancelCause(context.TODO())
	call := s.nextServerClient.Go("Server.ReceivePutRequest", req, &hoge, make(chan *rpc.Call, 1))
	s.cancel[req.ClientID][req.Opid] = cancel
	log.Printf("set cancel func: server_%d, cancel map: %+v\n", s.serverId, s.cancel)
	// // tailに送った後に死ぬ
	// // すでに送信後なのでtailがクライアントにバリューを送ってくれる、問題なし
	// if s.serverId == 2 && req.Key == "key21" {
	// 	log.Printf("server_%d hang: req: %+v\n", s.serverId, req)
	// 	for {
	// 	}
	// }
	select {
	case <-ctx.Done():
		cause := context.Cause(ctx)
		// successorが死んだのが原因で処理が進まなかった場合はやり直す
		if strings.Contains(cause.Error(), ErrSuccessorDied.Error()) {
			log.Printf("server_%d re send put request forward, req: %+v\n", s.serverId, req)
			s.ReceivePutRequest(req, res)
			// caller:ReceivePutRequestの方でもコールバックをクライアントに二重で送ってしまうためreturnする
			return nil
		}
	case c := <-call.Done:
		if c.Error != nil {
			log.Fatal(c.Error)
		}
	}
	*res = hoge
	log.Printf("server_%d receive put response\n", s.serverId)
	// tailが処理できたことを示すのでsentから削除する
	delete(s.sent[req.ClientID], req.Opid)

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

// tailがgetリクエストを受け取った時にhead側のidも更新する
func (s *Server) SyncID(ids IDSyncRes, hoge *int) error {
	log.Printf("server_%d: sync id: ids: %+v\n", s.serverId, ids)
	s.gid.Store(ids.Gid)
	s.opID[ids.ClientId] = ids.Opid
	return nil
}

func (s *Server) ReconfigPrevServer(req ReconfigRequest, hoge *int) error {
	log.Printf("self: %+v: replace prev server: %+v with %+v\n", s, s.prev, req.Server)
	s.prev = req.Server
	*hoge = 1

	s.initPrevServerClient()
	return nil
}

func (s *Server) ReconfigNextServer(req ReconfigRequest, hoge *int) error {
	log.Printf("self: %+v: replace next server: %+v with %+v\n", s, s.next, req.Server)
	s.next = req.Server
	*hoge = 1

	s.initNextServerClient()
	return nil
}

func (s *Server) initPrevServerClient() {
	if s.prev == nil {
		s.prevServerClient = nil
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
		s.nextServerClient = nil
		return
	}
	nextServerClient, err := rpc.Dial("tcp", s.next.ServerListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	s.nextServerClient = nextServerClient
	log.Printf("next server: %s\n", s.next.ServerListenAddr)
}

// tailに送ったけど返ってきていないリクエストの整理をする
// head[1, 2, 3] -> middle[1, 2] -> tail[1]

// sentにもhistにもあるものがtailに送ったけどレスポンスが来ていないもの
func (s *Server) ReconfigSentRequest(hoge string, fuga *int) error {
	log.Printf("server_%d sent: %+v, hist: %+v, cancel: %+v\n", s.serverId, s.sent, s.hist, s.cancel)
	for clientID, keyValue := range s.hist {
		for opid := range s.sent[clientID] {
			if _, ok := keyValue[opid]; ok {
				// すでにhistに存在しているものなのでsentとして持っておく必要はない
				delete(s.sent[clientID], opid)
				cancel := s.cancel[clientID][opid]
				delete(s.cancel[clientID], opid)
				cancel(ErrSuccessorDied)
			}
		}
	}
	log.Printf("server_%d sent: %+v, hist: %+v\n", s.serverId, s.sent, s.hist)
	return nil
}

// 故障サーバーがprevから受け取ったがnextに送れていないものを整理する
// nextのhistを受け取る
// nextのhistになくてprevのsentだけにあるものが再送信対象なので
// 一度キャンセルして、ReceivePutRequest内で再送信するようする
func (s *Server) ResolveUnsentRequest(req map[string]map[uint32]bool, hoge *int) error {
	log.Printf("ResolveUnsentRequest: server_%d s.sent: %+v, next: %+v\n", s.serverId, s.sent, req)
	for clientID, keyValue := range s.sent {
		hist := req[clientID]
		for opid, _ := range keyValue {
			if _, ok := hist[opid]; !ok {
				delete(s.sent[clientID], opid)
				cancel := s.cancel[clientID][opid]
				delete(s.cancel[clientID], opid)
				// 死んだサーバーへの送信をキャンセル
				cancel(ErrSuccessorDied)
			}
		}
	}
	*hoge = 1
	return nil
}

// 自身では処理したがtailから返ってきていないものを返す
func (s *Server) Hist(hoge int, sent *map[string]map[uint32]bool) error {
	*sent = s.hist
	return nil
}
