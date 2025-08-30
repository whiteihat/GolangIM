package main

import (
	"fmt"
	"net"
	"sync"
)

type Server struct {
	Ip   string
	Port int

	// 在线用户列表
	OnlineUsers map[string]*User
	usersMu     sync.RWMutex

	// 消息广播的channel
	MsgChan chan string
}

func NewServer(ip string, port int) *Server {
	return &Server{
		Ip:          ip,
		Port:        port,
		OnlineUsers: make(map[string]*User),
		MsgChan:     make(chan string),
	}
}

func (s *Server) Start() {
	// Listen for incoming connections
	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", s.Ip, s.Port))
	if err != nil {
		fmt.Println("Error starting server:", err)
		return
	}
	// Close the listener when the server is done
	defer listener.Close()

	// 启动一个 goroutine 来处理消息广播
	go s.startBroadcaster()
	// 打印服务器启动信息
	fmt.Printf("Server started on %s:%d\n", s.Ip, s.Port)

	for {
		// Accept connections
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			continue
		}

		// Handle connection
		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	// 创建用户
	user := NewUser(conn, s)

	s.usersMu.Lock()
	s.OnlineUsers[user.id] = user
	s.usersMu.Unlock()

	// 启动用户服务
	user.Start()

	select {}
}

func (s *Server) startBroadcaster() {
	for msg := range s.MsgChan {
		s.usersMu.Lock()
		for _, user := range s.OnlineUsers {
			user.SendChan <- msg
		}
		s.usersMu.Unlock()
	}
}
