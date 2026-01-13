package main

import (
	"context"
	"io"
	"myplugin/proto"
	"myplugin/shared"
	"os/exec"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
)

type GrpcClient struct {
	plugin.Plugin
	client proto.GreeterClient
}

func (p *GrpcClient) GRPCClient(ctx context.Context, broker *plugin.GRPCBroker, conn *grpc.ClientConn) (interface{}, error) {
	return proto.NewGreeterClient(conn), nil
}

func (p *GrpcClient) GRPCServer(*plugin.GRPCBroker, *grpc.Server) error {
	return nil
}

func main() {
	hclog.DefaultOutput = io.Discard
	client := plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig: shared.Handshake,
		Cmd:             exec.Command("python", "plugin-python/plugin.py"),
		Plugins: plugin.PluginSet{
			"greeter": &GrpcClient{},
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
}
