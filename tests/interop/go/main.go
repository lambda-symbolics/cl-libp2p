package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func expect(r io.Reader, want []byte) {
	got := make([]byte, len(want))
	_, err := io.ReadFull(r, got)
	check(err)
	if !bytes.Equal(got, want) {
		log.Fatalf("received %x, expected %x", got, want)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	check(err)
	defer h.Close()
	done := make(chan struct{})
	h.SetStreamHandler("/cl-libp2p/test/1", func(s network.Stream) {
		defer close(done)
		defer s.Close()
		expect(s, []byte{0, 128, 255})
		_, err := s.Write([]byte{255, 128, 0})
		check(err)
		back, err := h.NewStream(ctx, s.Conn().RemotePeer(), "/cl-libp2p/back/1")
		check(err)
		defer back.Close()
		_, err = back.Write([]byte{42})
		check(err)
		expect(back, []byte{43})
	})
	fmt.Printf("%s/p2p/%s\n", h.Addrs()[0], h.ID())
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal(ctx.Err())
	}
}
