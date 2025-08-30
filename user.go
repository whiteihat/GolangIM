package main

import (
	"net"
	"github.com/google/uuid"
)

type User struct {
	ID   string
	Addr string
	Chan chan string
	Conn net.Conn
}

// 创建一个新的用户
func NewUser(conn net.Conn) *User {
	return &User{
		ID:   generateID(),
		Addr: conn.RemoteAddr().String(),
		Chan: make(chan string),
		Conn: conn,
	}
}

func (u *User) Start() {
	// 启动一个 goroutine 来处理用户消息
	go u.ListenMessages()
}

func (u *User) Stop() {
	// 关闭用户连接
	u.Conn.Close()
}

// 监听用户消息,一旦有新消息就发送给用户
func (u *User) ListenMessages() {
	for msg := range u.Chan {
		_, err := u.Conn.Write([]byte(msg + "\n"))
		if err != nil {
			return
		}
	}
}

func generateID() string {
	return uuid.New().String()
}
