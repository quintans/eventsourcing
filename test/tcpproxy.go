package test

import (
	"io"
	"net"
	"sync"
)

// TCPProxy forwards connections to a target and can be stopped and started again,
// to simulate a network outage between a client and a server.
type TCPProxy struct {
	target string
	addr   string

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
}

// NewTCPProxy creates a proxy to the target, in a free local port. It starts stopped.
func NewTCPProxy(target string) (*TCPProxy, error) {
	// reserve a port
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		return nil, err
	}

	return &TCPProxy{
		target: target,
		addr:   addr,
		conns:  map[net.Conn]struct{}{},
	}, nil
}

// Addr returns the address the clients should connect to. It does not change between starts.
func (p *TCPProxy) Addr() *net.TCPAddr {
	addr, _ := net.ResolveTCPAddr("tcp", p.addr)
	return addr
}

// Start accepts connections. It does nothing if it is already started.
func (p *TCPProxy) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.listener != nil {
		return nil
	}

	l, err := net.Listen("tcp", p.addr)
	if err != nil {
		return err
	}
	p.listener = l

	go p.accept(l)

	return nil
}

func (p *TCPProxy) accept(l net.Listener) {
	for {
		client, err := l.Accept()
		if err != nil {
			return
		}
		go p.forward(l, client)
	}
}

func (p *TCPProxy) forward(l net.Listener, client net.Conn) {
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		client.Close()
		return
	}

	p.mu.Lock()
	// stopped while connecting
	if p.listener != l {
		p.mu.Unlock()
		client.Close()
		server.Close()
		return
	}
	p.conns[client] = struct{}{}
	p.conns[server] = struct{}{}
	p.mu.Unlock()

	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		done <- struct{}{}
	}
	go pipe(server, client)
	go pipe(client, server)

	// when one side ends, the other has to end as well
	<-done
	client.Close()
	server.Close()
	<-done

	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, server)
	p.mu.Unlock()
}

// Stop refuses new connections and drops the current ones.
func (p *TCPProxy) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.listener == nil {
		return
	}
	p.listener.Close()
	p.listener = nil

	for c := range p.conns {
		c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
}
