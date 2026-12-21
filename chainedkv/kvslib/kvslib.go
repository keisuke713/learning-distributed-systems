package kvslib

import (
	"learning-distributed-systems/chainedkv/chainedkv"
	"log"
	"net"
	"net/rpc"

	"github.com/DistributedClocks/tracing"
)

// Actions to be recorded by kvslib (as part of ktrace, put trace, get trace):

type KvslibStart struct {
	ClientId string
}

type KvslibStop struct {
	ClientId string
}

type Put struct {
	ClientId string
	OpId     uint32
	Key      string
	Value    string
}

type PutResultRecvd struct {
	OpId uint32
	GId  uint64
	Key  string
}

type Get struct {
	ClientId string
	OpId     uint32
	Key      string
}

type GetResultRecvd struct {
	OpId  uint32
	GId   uint64
	Key   string
	Value string
}

type HeadReq struct {
	ClientId string
}

type HeadResRecvd struct {
	ClientId string
	ServerId uint8
}

type TailReq struct {
	ClientId string
}

type TailResRecvd struct {
	ClientId string
	ServerId uint8
}

// NotifyChannel is used for notifying the client about a mining result.
type NotifyChannel chan ResultStruct

type ResultStruct struct {
	OpId   uint32
	GId    uint64
	Result string
}

type RequestLog struct {
	Key   string
	Value string
}

type KVS struct {
	notifyCh NotifyChannel
	tracer   *tracing.Tracer
	clientId string
	// dialしているcoord側のアドレス
	coordClient *rpc.Client
	// serverからのリクエストを待つ
	localServerIPPort string
	// dialしているHead側のアドレス
	remoteHeadServerAddr string
	headServerClient     *rpc.Client
	// dialしているTail側のアドレス
	remoteTailServerAddr string
	tailServerClient     *rpc.Client

	serverListener net.Listener

	// serverからopid返ってきたけど値が返ってきていない
	// opidでなくkeyごとに管理しようとしたが(そうすることでサーバーから返信が来ていないやつも再送信できる)
	// 実際のresultはopid,valueのみ返ってくるためpendingから削除することができない
	putPending map[uint32]RequestLog
	getPending map[uint32]RequestLog
}

func NewKVS() *KVS {
	return &KVS{
		putPending: make(map[uint32]RequestLog),
		getPending: make(map[uint32]RequestLog),
	}
}

// Start Starts the instance of KVS to use for connecting to the system with the given coord's IP:port.
// The returned notify-channel channel must have capacity ChCapacity and must be used by kvslib to deliver
// all get/put output notifications. ChCapacity determines the concurrency
// factor at the client: the client will never have more than ChCapacity number of operations outstanding (pending concurrently) at any one time.
// If there is an issue with connecting to the coord, this should return an appropriate err value, otherwise err should be set to nil.
func (d *KVS) Start(localTracer *tracing.Tracer, clientId string, coordIPPort string, localCoordIPPort string, localHeadServerIPPort string, localTailServerIPPort string, chCapacity int) (NotifyChannel, error) {
	d.notifyCh = make(NotifyChannel, chCapacity)
	d.tracer = localTracer
	d.clientId = clientId
	d.localServerIPPort = localHeadServerIPPort

	client, err := rpc.Dial("tcp", coordIPPort)
	if err != nil {
		log.Fatal("failed to dial: ", err)
	}
	d.coordClient = client

	// サーバーからの結果を受信する
	// DefaultServerを用いると複数のKVSでそれぞれのサーバーを運用することができない(=一つのKVSステートのみ参照する)ため、
	// KVSインスタンスごとにサーバーを立ち上げる
	s := rpc.NewServer()
	s.Register(d)
	l, err := net.Listen("tcp", d.localServerIPPort)
	if err != nil {
		log.Fatal("failed to listen: ", err)
	}
	// TODO: Stopした時Accept処理を終了させるようにする
	go s.Accept(l)
	log.Printf("server listener: %s\n", d.localServerIPPort)
	d.serverListener = l

	// coordからの通知を受信する
	coordS := rpc.NewServer()
	coordS.Register(d)
	coordL, err := net.Listen("tcp", localCoordIPPort)
	if err != nil {
		log.Fatal("failed to listen: ", err)
	}
	go coordS.Accept(coordL)
	log.Printf("coord listener: %s\n", localCoordIPPort)

	return d.notifyCh, nil
}

// Get  non-blocking request from the client to make a get call for a given key.
// In case there is an underlying issue (for example, servers/coord cannot be reached),
// this should return an appropriate err value, otherwise err should be set to nil. Note that this call is non-blocking.
// The returned value must be delivered asynchronously to the client via the notify-channel channel returned in the Start call.
// The value opId is used to identify this request and associate the returned value with this request.

func (d *KVS) Get(tracer *tracing.Tracer, clientId string, key string) (uint32, error) {
	// tailのipaddressを取得
	serverAddr := d.fetchTailServerAddr()
	log.Printf("server listen addr: %s\n", serverAddr)

	client, err := d.getOrDialTailServer(serverAddr)
	if err != nil {
		return 0, err
	}
	req := chainedkv.ServerRequest{
		ClientID:        clientId,
		Key:             key,
		CallBackAddress: d.localServerIPPort,
	}
	var objID uint32
	err = client.Call("Server.Get", req, &objID)
	if err != nil {
		return 0, err
	}
	d.getPending[objID] = RequestLog{key, ""}
	log.Printf("set get pending: %+v\n", d.getPending)
	return objID, nil
}

// Put non-blocking request from the client to update the value associated with a key.
// In case there is an underlying issue (for example, the servers/coord cannot be reached),
// this should return an appropriate err value, otherwise err should be set to nil. Note that this call is non-blocking.
// The value opId is used to identify this request and associate the returned value with this request.
// The returned value must be delivered asynchronously via the notify-channel channel returned in the Start call.
func (d *KVS) Put(tracer *tracing.Tracer, clientId string, key string, value string) (uint32, error) {
	// headのipaddressを取得
	serverAddr := d.fetchHeadServerAddr()
	log.Printf("server listen addr: %s\n", serverAddr)

	client, err := d.getOrDialHeadServer(serverAddr)
	if err != nil {
		return 0, err
	}
	req := chainedkv.ServerRequest{
		ClientID:        clientId,
		Key:             key,
		Value:           value,
		CallBackAddress: d.localServerIPPort,
	}
	var objID uint32
	err = client.Call("Server.Put", req, &objID)
	if err != nil {
		return 0, err
	}
	d.putPending[objID] = RequestLog{key, value}
	log.Printf("set put pending: %+v\n", d.putPending)
	return uint32(objID), nil
}

// Stop Stops the KVS instance from communicating with the KVS and from delivering any results via the notify-channel.
// This call always succeeds.
func (d *KVS) Stop() {
	// connectin close
	d.coordClient.Close()
	d.headServerClient.Close()
	d.tailServerClient.Close()
	// rpcServerが動いている段階でクローズするとエラーが出るので一旦コメントアウト
	// d.serverListener.Close()
	close(d.notifyCh)
	return
}

// rpc implementation
// Put/Getの結果を受信しchannelに送信する
func (d *KVS) ReceiveResult(res chainedkv.ResultStruct, hoge *int) error {
	log.Printf("clientID: %s receive res: %+v\n", d.clientId, res)
	// 返信が返ってきたのでペンディングリストから削除する
	delete(d.getPending, res.OpId)
	delete(d.putPending, res.OpId)
	d.notifyCh <- ResultStruct(res)
	// TODO
	// 今回のget以外の結果が返ってきた時discardする
	// for文にしておく
	*hoge = 1
	return nil
}

// サーバーが死んだ通知を受け取る
func (d *KVS) NotifyServerDead(hoge string, fuga *int) error {
	log.Printf("server dead: put pending: %+v, get pendng: %+v\n", d.putPending, d.getPending)
	headServerAddr := d.fetchHeadServerAddr()
	headClient, err := d.getOrDialHeadServer(headServerAddr)
	if err != nil {
		log.Fatal(err)
	}

	tailServerAddr := d.fetchTailServerAddr()
	tailClient, err := d.getOrDialTailServer(tailServerAddr)
	if err != nil {
		log.Fatal(err)
	}
	// TODO: mapを使うとobjIDをソートできない
	for k, v := range d.putPending {
		delete(d.putPending, k)
		var objID uint32
		log.Printf("re send put request: %+v to %s\n", v, tailServerAddr)
		err := headClient.Call("Server.Put", chainedkv.ServerRequest{
			ClientID:        d.clientId,
			Key:             v.Key,
			Value:           v.Value,
			CallBackAddress: d.localServerIPPort,
		}, &objID)
		if err != nil {
			log.Fatal(err)
		}
		d.putPending[objID] = v
	}
	for k, v := range d.getPending {
		delete(d.getPending, k)
		var objID uint32
		log.Printf("re send get request: %+v to %s\n", v, tailServerAddr)
		err := tailClient.Call("Server.Get", chainedkv.ServerRequest{
			ClientID:        d.clientId,
			Key:             v.Key,
			CallBackAddress: d.localServerIPPort,
		}, &objID)
		if err != nil {
			log.Fatal(err)
		}
		d.getPending[objID] = v
	}
	// TODO
	// 例えtailが死んだ時でもputが完了していない可能性もあるので一度getして再度送信する
	// 真ん中のサーバーが死んだ時は不要なのか？
	return nil
}

// putの際はheadに対してリクエストを送信するのでcoordに対して問い合わせを行う
func (d *KVS) fetchHeadServerAddr() string {
	var headAddr string
	err := d.coordClient.Call("Coord.ResolveHeadAddr", 1, &headAddr)
	if err != nil {
		log.Fatal("failed to fetch head addr:", err)
	}
	return headAddr
}

// すでに接続済みかつcoordから渡された現在のheadのサーバーのアドレスと等しい場合のみコネクションを使い回す
func (d *KVS) getOrDialHeadServer(headServerAddr string) (*rpc.Client, error) {
	if d.headServerClient != nil && d.remoteHeadServerAddr == headServerAddr {
		return d.headServerClient, nil
	}

	d.remoteHeadServerAddr = headServerAddr
	client, err := rpc.Dial("tcp", headServerAddr)
	if err != nil {
		return nil, err
	}
	d.headServerClient = client
	return d.headServerClient, nil
}

// getの際はtailに対してリクエストを送信するのでcoordに対して問い合わせを行う
func (d *KVS) fetchTailServerAddr() string {
	var tailAddr string
	err := d.coordClient.Call("Coord.ResolveTailAddr", 1, &tailAddr)
	if err != nil {
		log.Fatal("failed to fetch tail addr:", err)
	}
	return tailAddr
}

// すでに接続済みかつcoordから渡された現在のtailサーバーのアドレスと等しい場合のみコネクションを使い回す
func (d *KVS) getOrDialTailServer(tailServerAddr string) (*rpc.Client, error) {
	if d.tailServerClient != nil && d.remoteTailServerAddr == tailServerAddr {
		return d.tailServerClient, nil
	}

	d.remoteTailServerAddr = tailServerAddr
	client, err := rpc.Dial("tcp", tailServerAddr)
	if err != nil {
		return nil, err
	}
	d.tailServerClient = client
	return d.tailServerClient, nil
}
