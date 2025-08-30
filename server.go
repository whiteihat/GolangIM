package main

import (
	"fmt"
	"io"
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

	go s.startMsgBroadcaster()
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
	// Handle the connection
	user := NewUser(conn)
	user.Start()

	// Register the user
	s.usersMu.Lock()
	s.OnlineUsers[user.ID] = user
	s.usersMu.Unlock()

	// 广播用户上线消息
	s.Broadcast(user, " join!\r")

	// 接受客户端发来的消息
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := user.Conn.Read(buf)
			if n == 0 {
				s.Broadcast(user, " left!\r")
				return
			}
			if err != nil && err != io.EOF {
				fmt.Println("Error reading from user:", err)
				return
			}
			// 提取消息内容,去除\r\n
			msg := string(buf[:n-1])
			s.Broadcast(user, msg)
		}
	}()

	select {}
}

func (s *Server) startMsgBroadcaster() {
	for {
		msg := <-s.MsgChan
		s.usersMu.Lock()
		for _, user := range s.OnlineUsers {
			user.Chan <- msg
		}
		s.usersMu.Unlock()
	}
}

// 广播用户上线消息
func (s *Server) Broadcast(user *User, msg string) {
	sendMsg := user.ID + msg
	s.MsgChan <- sendMsg
}
