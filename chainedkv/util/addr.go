package util

import (
	"log"
	"net"
)

// fcheck用にランダムなアドレスを一つピックアップする
func AssigLocalAddr() string {
	ips, err := net.LookupIP("127.0.0.1")
	if err != nil {
		log.Fatal(err)
	}

	conn, err := net.ListenUDP("udp", &net.UDPAddr{
		IP:   ips[0],
		Port: 0,
	})
	if err != nil {
		log.Fatal(err)
	}

	defer conn.Close()
	return conn.LocalAddr().String()
}
