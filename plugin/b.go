package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	pb "myplugin/ssh"

	"github.com/hashicorp/go-plugin"
	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc"
)

type SSHProtocolServer struct {
	plugin.Plugin
	pb.UnimplementedSSHProtocolServiceServer
	sessions sync.Map // session_id -> *SessionContext
	forwards sync.Map // forward_id -> *ForwardContext
}

type SessionContext struct {
	ID              string
	Config          *ssh.ClientConfig
	Client          *ssh.Client
	ServerConn      net.Conn
	ClientConn      net.Conn
	Ready           bool
	ReadyChan       chan struct{}
	TransportStream pb.SSHProtocolService_SSHTransportServer
	mu              sync.Mutex
}

type ForwardContext struct {
	ID      string
	Channel ssh.Channel
	mu      sync.Mutex
}

func NewSSHProtocolServer() *SSHProtocolServer {
	return &SSHProtocolServer{}
}

func (s *SSHProtocolServer) InitializeSession(ctx context.Context, req *pb.InitializeSessionRequest) (*pb.InitializeSessionResponse, error) {
	var authMethods []ssh.AuthMethod

	if req.Password != "" {
		authMethods = append(authMethods, ssh.Password(req.Password))
	}

	if len(req.PrivateKey) > 0 {
		var signer ssh.Signer
		var err error

		if req.Passphrase != "" {
			signer, err = ssh.ParsePrivateKeyWithPassphrase(req.PrivateKey, []byte(req.Passphrase))
		} else {
			signer, err = ssh.ParsePrivateKey(req.PrivateKey)
		}

		if err != nil {
			return &pb.InitializeSessionResponse{
				Success:      false,
				ErrorMessage: fmt.Sprintf("解析私钥失败: %v", err),
			}, nil
		}
		authMethods = append(authMethods, ssh.PublicKeys(signer))
	}

	config := &ssh.ClientConfig{
		User:            req.User,
		Auth:            authMethods,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         30 * time.Second,
	}

	sessionID := fmt.Sprintf("session-%d", time.Now().UnixNano())

	session := &SessionContext{
		ID:        sessionID,
		Config:    config,
		Ready:     false,
		ReadyChan: make(chan struct{}),
	}

	s.sessions.Store(sessionID, session)

	log.Printf("会话初始化: %s (用户: %s)", sessionID, req.User)

	return &pb.InitializeSessionResponse{
		Success:   true,
		SessionId: sessionID,
	}, nil
}

func (s *SSHProtocolServer) SSHTransport(stream pb.SSHProtocolService_SSHTransportServer) error {
	// 接收第一个包获取 session_id
	firstPkt, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("接收第一个包失败: %v", err)
	}

	sessionID := firstPkt.SessionId
	val, ok := s.sessions.Load(sessionID)
	if !ok {
		return fmt.Errorf("会话不存在: %s", sessionID)
	}

	session := val.(*SessionContext)
	session.mu.Lock()
	session.TransportStream = stream
	session.mu.Unlock()

	// 创建虚拟连接对
	clientConn, serverConn := net.Pipe()
	session.ClientConn = clientConn
	session.ServerConn = serverConn

	// 启动 SSH 客户端握手
	go func() {
		c, chans, reqs, err := ssh.NewClientConn(serverConn, "tcp", session.Config)
		if err != nil {
			log.Printf("SSH 握手失败: %v", err)
			serverConn.Close()
			return
		}

		session.mu.Lock()
		session.Client = ssh.NewClient(c, chans, reqs)
		session.Ready = true
		close(session.ReadyChan)
		session.mu.Unlock()

		log.Printf("SSH 会话就绪: %s", sessionID)

		// 通知 A 程序连接就绪
		stream.Send(&pb.TransportPacket{
			SessionId: sessionID,
			Ready:     true,
		})

		// 保持连接
		go ssh.DiscardRequests(reqs)
	}()

	errChan := make(chan error, 2)

	// 从虚拟连接读取 SSH 协议数据，发送给 A 程序
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, err := clientConn.Read(buf)
			if err != nil {
				if err != io.EOF {
					errChan <- fmt.Errorf("读取客户端连接失败: %v", err)
				}
				return
			}

			if err := stream.Send(&pb.TransportPacket{
				SessionId: sessionID,
				Data:      buf[:n],
			}); err != nil {
				errChan <- fmt.Errorf("发送数据失败:  %v", err)
				return
			}
		}
	}()

	// 从 A 程序接收 TCP 数据，写入虚拟连接
	go func() {
		// 处理第一个包的数据
		if len(firstPkt.Data) > 0 {
			if _, err := clientConn.Write(firstPkt.Data); err != nil {
				errChan <- err
				return
			}
		}

		for {
			pkt, err := stream.Recv()
			if err != nil {
				if err != io.EOF {
					errChan <- fmt.Errorf("接收数据失败: %v", err)
				}
				return
			}

			if len(pkt.Data) > 0 {
				if _, err := clientConn.Write(pkt.Data); err != nil {
					errChan <- fmt.Errorf("写入客户端连接失败: %v", err)
					return
				}
			}
		}
	}()

	// 等待错误或连接关闭
	err = <-errChan
	log.Printf("SSH 传输结束: %s, 原因: %v", sessionID, err)

	clientConn.Close()
	if session.Client != nil {
		session.Client.Close()
	}

	return err
}

func (s *SSHProtocolServer) OpenForward(ctx context.Context, req *pb.OpenForwardRequest) (*pb.OpenForwardResponse, error) {
	val, ok := s.sessions.Load(req.SessionId)
	if !ok {
		return &pb.OpenForwardResponse{
			Success:      false,
			ErrorMessage: "会话不存在",
		}, nil
	}

	session := val.(*SessionContext)

	// 等待 SSH 连接就绪
	select {
	case <-session.ReadyChan:
	case <-time.After(30 * time.Second):
		return &pb.OpenForwardResponse{
			Success:      false,
			ErrorMessage: "等待 SSH 连接就绪超时",
		}, nil
	}

	if session.Client == nil {
		return &pb.OpenForwardResponse{
			Success:      false,
			ErrorMessage: "SSH 客户端未初始化",
		}, nil
	}

	// 打开 direct-tcpip 通道
	addr := fmt.Sprintf("%s:%d", req.RemoteHost, req.RemotePort)

	channel, reqs, err := session.Client.OpenChannel("direct-tcpip", ssh.Marshal(&struct {
		Host       string
		Port       uint32
		OriginAddr string
		OriginPort uint32
	}{
		Host:       req.RemoteHost,
		Port:       req.RemotePort,
		OriginAddr: "127.0.0.1",
		OriginPort: 0,
	}))

	if err != nil {
		return &pb.OpenForwardResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("打开通道失败: %v", err),
		}, nil
	}

	go ssh.DiscardRequests(reqs)

	forwardID := fmt.Sprintf("forward-%d", time.Now().UnixNano())

	forward := &ForwardContext{
		ID:      forwardID,
		Channel: channel,
	}

	s.forwards.Store(forwardID, forward)

	log.Printf("转发通道已打开: %s -> %s", forwardID, addr)

	return &pb.OpenForwardResponse{
		Success:   true,
		ForwardId: forwardID,
	}, nil
}

func (s *SSHProtocolServer) ForwardData(stream pb.SSHProtocolService_ForwardDataServer) error {
	// 接收第一个包
	firstPkt, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("接收第一个包失败: %v", err)
	}

	forwardID := firstPkt.ForwardId
	val, ok := s.forwards.Load(forwardID)
	if !ok {
		return fmt.Errorf("转发通道不存在: %s", forwardID)
	}

	forward := val.(*ForwardContext)
	errChan := make(chan error, 2)

	// 从 Channel 读取，发送给 A 程序
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, err := forward.Channel.Read(buf)
			if err != nil {
				if err == io.EOF {
					stream.Send(&pb.ForwardPacket{
						ForwardId: forwardID,
						Eof:       true,
					})
				} else {
					errChan <- fmt.Errorf("读取 Channel 失败: %v", err)
				}
				return
			}

			if err := stream.Send(&pb.ForwardPacket{
				ForwardId: forwardID,
				Data:      buf[:n],
			}); err != nil {
				errChan <- fmt.Errorf("发送数据失败: %v", err)
				return
			}
		}
	}()

	// 从 A 程序接收，写入 Channel
	go func() {
		// 处理第一个包的数据
		if len(firstPkt.Data) > 0 {
			if _, err := forward.Channel.Write(firstPkt.Data); err != nil {
				errChan <- err
				return
			}
		}

		for {
			pkt, err := stream.Recv()
			if err != nil {
				if err != io.EOF {
					errChan <- fmt.Errorf("接收数据失败:  %v", err)
				}
				return
			}

			if pkt.Eof {
				forward.Channel.CloseWrite()
				return
			}

			if len(pkt.Data) > 0 {
				if _, err := forward.Channel.Write(pkt.Data); err != nil {
					errChan <- fmt.Errorf("写入 Channel 失败: %v", err)
					return
				}
			}
		}
	}()

	err = <-errChan
	log.Printf("转发通道关闭: %s, 原因: %v", forwardID, err)

	forward.Channel.Close()
	s.forwards.Delete(forwardID)

	return nil
}

func (p *SSHProtocolServer) GRPCServer(broker *plugin.GRPCBroker, s *grpc.Server) error {
	pb.RegisterSSHProtocolServiceServer(s, p)
	return nil
}

func (p *SSHProtocolServer) GRPCClient(ctx context.Context, broker *plugin.GRPCBroker, conn *grpc.ClientConn) (interface{}, error) {
	return nil, nil
}
