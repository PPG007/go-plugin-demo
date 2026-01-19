package main

import (
	"context"
	"io"
	"log"
	"myplugin/proto"
	"myplugin/shared"
	"myplugin/ssh"
	"os/exec"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
)

type GrpcClient struct {
	plugin.Plugin
	service string
}

func (p *GrpcClient) GRPCClient(ctx context.Context, broker *plugin.GRPCBroker, conn *grpc.ClientConn) (interface{}, error) {
	if p.service == "proxy" {
		return ssh.NewSSHProtocolServiceClient(conn), nil
	}
	return proto.NewGreeterClient(conn), nil
}

func (p *GrpcClient) GRPCServer(*plugin.GRPCBroker, *grpc.Server) error {
	return nil
}

func main() {
	hclog.DefaultOutput = io.Discard
	client := plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig: shared.Handshake,
		Cmd:             exec.Command("plugin/proxy"),
		Plugins: plugin.PluginSet{
			"greeter": &GrpcClient{service: "greeter"},
			"proxy":   &GrpcClient{service: "proxy"},
		},
		AllowedProtocols: []plugin.Protocol{
			plugin.ProtocolGRPC,
		},
	})
	defer client.Kill()

	rpcClient, err := client.Client()
	if err != nil {
		panic(err)
	}

	raw, err := rpcClient.Dispense("greeter")
	if err != nil {
		panic(err)
	}

	greeter := raw.(proto.GreeterClient)
	resp, err := greeter.SayHello(context.Background(), &proto.EmptyRequest{})
	if err != nil {
		panic(err)
	}

	println("Response from plugin:", resp.Value)

	raw, err = rpcClient.Dispense("proxy")
	if err != nil {
		panic(err)
	}
	proxy, err := shared.NewProxyServer(raw.(ssh.SSHProtocolServiceClient), "192.168.5.21:22")
	if err != nil {
		panic(err)
	}

	if err := proxy.Initialize("user", "123456"); err != nil {
		log.Fatalf("初始化失败: %v", err)
	}

	if err := proxy.StartSOCKS5("127.0.0.1:8888"); err != nil {
		log.Fatalf("启动 SOCKS5 失败:  %v", err)
	}
}
