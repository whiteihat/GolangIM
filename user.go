package main

import (
	"fmt"
	"io"
	"net"

	"github.com/google/uuid"
)

type User struct {
	id       string
	addr     string
	SendChan chan string
	conn     net.Conn
	server   *Server
}

// 创建一个新的用户
func NewUser(conn net.Conn, server *Server) *User {
	return &User{
		id:       generateID(),
		addr:     conn.RemoteAddr().String(),
		SendChan: make(chan string),
		conn:     conn,
		server:   server,
	}
}

func (u *User) Start() {
	// 广播用户上线消息
	u.broadcast("join!\r")
	// 启动一个 goroutine 来发送消息到客户端用户
	go u.sendMessage()
	// 启动一个 goroutine 来读取客户端用户消息
	go u.readMessage()
}

func (u *User) Stop() {
	u.conn.Close()
	close(u.SendChan)
}

// 监听用户消息,一旦有新消息就发送给用户
func (u *User) sendMessage() {
	for msg := range u.SendChan {
		_, err := u.conn.Write([]byte(msg + "\n"))
		if err != nil {
			return
		}
	}
}

func (u *User) readMessage() {
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := u.conn.Read(buf)
			if n == 0 {
				u.broadcast("left!\r")
				return
			}
			if err != nil && err != io.EOF {
				fmt.Println("Error reading from user:", err)
				return
			}
			// 提取消息内容,去除\r\n
			msg := string(buf[:n-1])
			u.broadcast(msg)
		}
	}()
}

// 广播用户消息
func (u *User) broadcast(msg string) {
	sendMsg := u.id + " " + msg
	u.server.MsgChan <- sendMsg
}

func generateID() string {
	return uuid.New().String()
}
