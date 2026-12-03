package kvslib

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"learning-distributed-systems/chainedkv/chainedkv"
	"log"
	"net"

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

type KVS struct {
	notifyCh              NotifyChannel
	tracer                *tracing.Tracer
	clientId              string
	localHeadServerIPPort string
	localTailServerIPPort string
	coordConn             net.Conn
}

func NewKVS() *KVS {
	return &KVS{
		notifyCh: nil,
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
	d.localHeadServerIPPort = localHeadServerIPPort
	d.localTailServerIPPort = localTailServerIPPort

	coordAddr, err := net.ResolveTCPAddr("tcp", coordIPPort)
	if err != nil {
		return nil, err
	}
	localCoordAddr, err := net.ResolveTCPAddr("tcp", localCoordIPPort)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialTCP("tcp", localCoordAddr, coordAddr)
	if err != nil {
		return nil, err
	}
	d.coordConn = conn

	return d.notifyCh, nil
}

// Get  non-blocking request from the client to make a get call for a given key.
// In case there is an underlying issue (for example, servers/coord cannot be reached),
// this should return an appropriate err value, otherwise err should be set to nil. Note that this call is non-blocking.
// The returned value must be delivered asynchronously to the client via the notify-channel channel returned in the Start call.
// The value opId is used to identify this request and associate the returned value with this request.
func (d *KVS) Get(tracer *tracing.Tracer, clientId string, key string) (uint32, error) {
	// headのipaddressを取得
	serverAddr := d.fetchHeadServerAddr()
	log.Printf("server listen addr: %s\n", serverAddr)

	// headに対してdialを行う
	conn, err := net.Dial("tcp", serverAddr)
	if err != nil {
		return 0, fmt.Errorf("oh dear god: %s\n", err.Error())
	}
	err = d.setGetRequest(conn, clientId, key)
	if err != nil {
		return 0, err
	}

	b := make([]byte, 1024)
	_, err = conn.Read(b)
	if err != nil {
		return 0, err
	}
	buf := &bytes.Buffer{}
	buf.Write(b)
	decoder := gob.NewDecoder(buf)
	var objID uint
	if err := decoder.Decode(&objID); err != nil {
		return 0, err
	}
	// 非同期でgetの結果が返ってくるのでコネクションを閉じずに待つ
	// 親のgorouineが終わる時点でおそらくconnectionも切れるので、引数として渡す
	go d.receiveGetResultAndNotify(conn)
	return uint32(objID), nil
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

	// headに対してdialを行う
	conn, err := net.Dial("tcp", serverAddr)
	if err != nil {
		return 0, fmt.Errorf("oh dear god: %s\n", err.Error())
	}
	err = d.sendPutRequest(conn, clientId, key, value)
	if err != nil {
		return 0, err
	}

	b := make([]byte, 1024)
	_, err = conn.Read(b)
	if err != nil {
		return 0, err
	}
	buf := &bytes.Buffer{}
	buf.Write(b)
	decoder := gob.NewDecoder(buf)
	var objID uint
	if err := decoder.Decode(&objID); err != nil {
		return 0, err
	}
	// 非同期でputの結果が返ってくるのでコネクションを閉じずに待つ
	// 親のgorouineが終わる時点でおそらくconnectionも切れるので、引数として渡す
	go d.receivePutResultAndNotify(conn)
	return uint32(objID), nil
}

// Stop Stops the KVS instance from communicating with the KVS and from delivering any results via the notify-channel.
// This call always succeeds.
func (d *KVS) Stop() {
	// connectin close
	d.coordConn.Close()
	close(d.notifyCh)
	return
}

// putの際はheadに対してリクエストを送信するのでcoordに対して問い合わせを行う
func (d *KVS) fetchHeadServerAddr() string {
	_, err := d.coordConn.Write([]byte("from kvs"))
	if err != nil {
		log.Fatal(err)
	}
	b := make([]byte, 1024)
	n, err := d.coordConn.Read(b)
	if err != nil {
		log.Fatal(err)
	}
	return string(b[:n])
}

func (d *KVS) setGetRequest(conn net.Conn, clientId, key string) error {
	var (
		buf     *bytes.Buffer = &bytes.Buffer{}
		encoder               = gob.NewEncoder(buf)
	)
	req := chainedkv.ServerRequest{
		ClientID: clientId,
		Type:     chainedkv.GetRequestType,
		Key:      key,
	}
	if err := encoder.Encode(req); err != nil {
		return err
	}
	_, err := conn.Write(buf.Bytes())
	return err
}

func (d *KVS) sendPutRequest(conn net.Conn, clientId, key, value string) error {
	var (
		buf     *bytes.Buffer = &bytes.Buffer{}
		encoder               = gob.NewEncoder(buf)
	)
	req := chainedkv.ServerRequest{
		ClientID: clientId,
		Type:     chainedkv.PutRequestType,
		Key:      key,
		Value:    value,
	}
	if err := encoder.Encode(req); err != nil {
		return err
	}
	_, err := conn.Write(buf.Bytes())
	return err
}

// putは非同期なので結果を別で受信する
func (d *KVS) receivePutResultAndNotify(conn net.Conn) {
	defer conn.Close()
	b := make([]byte, 1024)
	log.Println("wait goroutine response")
	_, err := conn.Read(b)
	if err != nil {
		log.Println("oop")
		log.Fatal(err)
	}
	var (
		buf     *bytes.Buffer = &bytes.Buffer{}
		decoder               = gob.NewDecoder(buf)
		res     ResultStruct
	)
	buf.Write(b)
	if err := decoder.Decode(&res); err != nil {
		log.Fatal(err)
	}
	log.Printf("in goroutine: put msg: %+v\n", res)
	d.notifyCh <- res
	// TODO
	// 今回のput以外の結果が返ってきた時discardする
	// for文にしておく
}

func (d *KVS) receiveGetResultAndNotify(conn net.Conn) {
	defer conn.Close()
	b := make([]byte, 1024)
	log.Println("wait goroutine response")
	_, err := conn.Read(b)
	if err != nil {
		log.Println("oop")
		log.Fatal(err)
	}
	var (
		buf     *bytes.Buffer = &bytes.Buffer{}
		decoder               = gob.NewDecoder(buf)
		res     ResultStruct
	)
	buf.Write(b)
	if err := decoder.Decode(&res); err != nil {
		log.Fatal(err)
	}
	log.Printf("in goroutine: get msg: %+v\n", res)
	d.notifyCh <- res
	// TODO
	// 今回のput以外の結果が返ってきた時discardする
	// for文にしておく
}
