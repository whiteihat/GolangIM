package main

import (
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/google/uuid"
)

type User struct {
	id       string
	name     string
	addr     string
	SendChan chan string
	conn     net.Conn
	server   *Server
}

// 创建一个新的用户
func NewUser(conn net.Conn, server *Server) *User {
	return &User{
		id:       generateID(),
		name:     conn.RemoteAddr().String(),
		addr:     conn.RemoteAddr().String(),
		SendChan: make(chan string),
		conn:     conn,
		server:   server,
	}
}

func (u *User) Start() {
	// 启动一个 goroutine 来发送消息到客户端用户
	go u.sendMessage()
	// 启动一个 goroutine 来读取客户端用户消息
	go u.readMessage()
}

func (u *User) Stop() {
	u.conn.Close()
	close(u.SendChan)
}

// 用户上线
func (u *User) Online() {
	u.server.usersMu.Lock()
	u.server.OnlineUsers[u.id] = u
	u.server.usersMu.Unlock()
	u.broadcast("joined!")
}

// 用户下线
func (u *User) Offline() {
	u.server.usersMu.Lock()
	delete(u.server.OnlineUsers, u.id)
	u.server.usersMu.Unlock()
	u.broadcast("left!")
}

// 一旦有消息，发送消息给用户
func (u *User) sendMessage() {
	for msg := range u.SendChan {
		_, err := u.conn.Write([]byte(msg + "\n"))
		if err != nil {
			return
		}
	}
}

// 监听用户消息，根据不同消息处理不同业务
func (u *User) readMessage() {
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := u.conn.Read(buf)
			if n == 0 {
				u.broadcast("left!")
				return
			}
			if err != nil && err != io.EOF {
				fmt.Println("Error reading from user:", err)
				return
			}
			// 提取消息内容,去除\n
			msg := string(buf[:n-1])

			// 处理用户消息，根据不同消息处理不同业务
			u.doMessage(msg)
		}
	}()
}

func (u *User) doMessage(msg string) {
	if msg == "who" {
		// 消息格式：who
		u.server.usersMu.RLock()
		for _, user := range u.server.OnlineUsers {
			onlineMsg := fmt.Sprintf("[%s] %s is online...", user.addr, user.name)
			u.SendChan <- onlineMsg
		}
		u.server.usersMu.RUnlock()
	} else if len(msg) >= 7 && msg[:7] == "rename|" {
		// 消息格式：rename|newName
		newName := strings.SplitN(msg, "|", 2)[1]
		newName = strings.TrimSpace(newName)

		if newName == "" {
			u.SendChan <- "重命名失败，名称不能为空"
			return
		}

		u.server.usersMu.Lock()
		u.name = newName
		u.server.usersMu.Unlock()
		u.SendChan <- "重命名成功为: " + newName
	} else {
		u.broadcast(msg)
	}
}

// 广播用户消息
func (u *User) broadcast(msg string) {
	sendMsg := u.id + " " + msg
	u.server.MsgChan <- sendMsg
}

func generateID() string {
	return uuid.New().String()
}
