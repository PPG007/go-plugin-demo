package shared

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	pb "myplugin/ssh"

	"google.golang.org/grpc"
)

type ProxyServer struct {
	grpcClient pb.SSHProtocolServiceClient
	grpcConn   *grpc.ClientConn
	sshConn    net.Conn
	sessionID  string
	ready      bool
	readyChan  chan struct{}
	mu         sync.Mutex
}

func NewProxyServer(client pb.SSHProtocolServiceClient, sshAddr string) (*ProxyServer, error) {

	// 连接 SSH 服务器
	sshConn, err := net.DialTimeout("tcp", sshAddr, 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("连接 SSH 服务器失败: %v", err)
	}

	log.Printf("已连接到 SSH 服务器: %s", sshAddr)

	return &ProxyServer{
		grpcClient: client,
		grpcConn:   nil,
		sshConn:    sshConn,
		readyChan:  make(chan struct{}),
	}, nil
}

func (p *ProxyServer) Initialize(user, password string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := p.grpcClient.InitializeSession(ctx, &pb.InitializeSessionRequest{
		User:     user,
		Password: password,
	})

	if err != nil {
		return fmt.Errorf("初始化会话失败: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("初始化失败: %s", resp.ErrorMessage)
	}

	p.sessionID = resp.SessionId
	log.Printf("会话已初始化: %s", p.sessionID)

	// 启动 SSH 传输层
	if err := p.startTransport(); err != nil {
		return fmt.Errorf("启动传输层失败: %v", err)
	}

	// 等待连接就绪
	select {
	case <-p.readyChan:
		log.Println("SSH 连接已就绪")
		return nil
	case <-time.After(30 * time.Second):
		return fmt.Errorf("等待 SSH 连接就绪超时")
	}
}

func (p *ProxyServer) startTransport() error {
	stream, err := p.grpcClient.SSHTransport(context.Background())
	if err != nil {
		return err
	}

	// 发送第一个包
	if err := stream.Send(&pb.TransportPacket{
		SessionId: p.sessionID,
	}); err != nil {
		return err
	}

	// 从 SSH 服务器读取，发送给 B 程序
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, err := p.sshConn.Read(buf)
			if err != nil {
				if err != io.EOF {
					log.Printf("读取 SSH 连接失败: %v", err)
				}
				return
			}

			if err := stream.Send(&pb.TransportPacket{
				SessionId: p.sessionID,
				Data:      buf[:n],
			}); err != nil {
				log.Printf("发送传输数据失败: %v", err)
				return
			}
		}
	}()

	// 从 B 程序接收，写入 SSH 服务器
	go func() {
		for {
			pkt, err := stream.Recv()
			if err != nil {
				if err != io.EOF {
					log.Printf("接收传输数据失败: %v", err)
				}
				return
			}

			if pkt.Ready {
				p.mu.Lock()
				if !p.ready {
					p.ready = true
					close(p.readyChan)
				}
				p.mu.Unlock()
				continue
			}

			if len(pkt.Data) > 0 {
				if _, err := p.sshConn.Write(pkt.Data); err != nil {
					log.Printf("写入 SSH 连接失败: %v", err)
					return
				}
			}
		}
	}()

	return nil
}

func (p *ProxyServer) StartSOCKS5(addr string) error {
	if !p.ready {
		return fmt.Errorf("SSH 连接未就绪")
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Printf("SOCKS5 代理启动:  %s", addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("接受连接失败: %v", err)
			continue
		}

		go p.handleSOCKS5(conn)
	}
}

func (p *ProxyServer) handleSOCKS5(client net.Conn) {
	defer client.Close()

	buf := make([]byte, 512)

	// SOCKS5 握手
	n, err := client.Read(buf)
	if err != nil || n < 2 || buf[0] != 5 {
		return
	}

	// 无需认证
	if _, err := client.Write([]byte{5, 0}); err != nil {
		return
	}

	// 读取请求
	n, err = client.Read(buf)
	if err != nil || n < 7 {
		return
	}

	if buf[1] != 1 { // 只支持 CONNECT
		client.Write([]byte{5, 7, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}

	var host string
	var port uint16

	switch buf[3] {
	case 1: // IPv4
		host = fmt.Sprintf("%d.%d.%d.%d", buf[4], buf[5], buf[6], buf[7])
		port = uint16(buf[8])<<8 | uint16(buf[9])
	case 3: // 域名
		hostLen := int(buf[4])
		host = string(buf[5 : 5+hostLen])
		port = uint16(buf[5+hostLen])<<8 | uint16(buf[6+hostLen])
	case 4: // IPv6
		host = fmt.Sprintf("[%02x%02x:%02x%02x:%02x%02x:%02x%02x:%02x%02x:%02x%02x:%02x%02x:%02x%02x]",
			buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
			buf[12], buf[13], buf[14], buf[15], buf[16], buf[17], buf[18], buf[19])
		port = uint16(buf[20])<<8 | uint16(buf[21])
	default:
		client.Write([]byte{5, 8, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}

	log.Printf("SOCKS5 请求: %s:%d", host, port)

	// 打开转发通道
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	resp, err := p.grpcClient.OpenForward(ctx, &pb.OpenForwardRequest{
		SessionId:  p.sessionID,
		RemoteHost: host,
		RemotePort: uint32(port),
	})
	cancel()

	if err != nil || !resp.Success {
		log.Printf("打开转发失败: %v, %s", err, resp.GetErrorMessage())
		client.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}

	forwardID := resp.ForwardId
	log.Printf("转发通道已建立: %s", forwardID)

	// 发送成功响应
	client.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})

	// 建立数据流
	stream, err := p.grpcClient.ForwardData(context.Background())
	if err != nil {
		log.Printf("建立转发流失败: %v", err)
		return
	}

	// 发送第一个包
	if err := stream.Send(&pb.ForwardPacket{
		ForwardId: forwardID,
	}); err != nil {
		log.Printf("发送初始包失败: %v", err)
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// 客户端 -> B 程序
	go func() {
		defer wg.Done()
		buf := make([]byte, 32*1024)
		for {
			n, err := client.Read(buf)
			if err != nil {
				stream.Send(&pb.ForwardPacket{
					ForwardId: forwardID,
					Eof:       true,
				})
				stream.CloseSend()
				return
			}

			if err := stream.Send(&pb.ForwardPacket{
				ForwardId: forwardID,
				Data:      buf[:n],
			}); err != nil {
				return
			}
		}
	}()

	// B 程序 -> 客户端
	go func() {
		defer wg.Done()
		for {
			pkt, err := stream.Recv()
			if err != nil {
				return
			}

			if pkt.Eof {
				return
			}

			if len(pkt.Data) > 0 {
				if _, err := client.Write(pkt.Data); err != nil {
					return
				}
			}
		}
	}()

	wg.Wait()
	log.Printf("连接关闭: %s", forwardID)
}

// func main() {
// 	proxy, err := NewProxyServer("localhost:50051", "YOUR_SSH_SERVER: 22")
// 	if err != nil {
// 		log.Fatalf("创建代理失败:  %v", err)
// 	}

// 	if err := proxy.Initialize("YOUR_USER", "YOUR_PASSWORD"); err != nil {
// 		log.Fatalf("初始化失败: %v", err)
// 	}

// 	if err := proxy.StartSOCKS5("127.0.0.1:8888"); err != nil {
// 		log.Fatalf("启动 SOCKS5 失败:  %v", err)
// 	}
// }
