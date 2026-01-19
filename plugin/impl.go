package main

import (
	"context"
	"myplugin/proto"
	"myplugin/shared"

	"github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
)

type PluginServer struct {
	plugin.Plugin
	proto.UnimplementedGreeterServer
}

func (*PluginServer) SayHello(ctx context.Context, req *proto.EmptyRequest) (*proto.StringResponse, error) {
	return &proto.StringResponse{Value: "Hello!"}, nil
}
func (p *PluginServer) GRPCServer(broker *plugin.GRPCBroker, s *grpc.Server) error {
	proto.RegisterGreeterServer(s, p)
	return nil
}

func (p *PluginServer) GRPCClient(ctx context.Context, broker *plugin.GRPCBroker, conn *grpc.ClientConn) (interface{}, error) {
	return nil, nil
}

func main() {
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: shared.Handshake,
		Plugins: plugin.PluginSet{
			"greeter": &PluginServer{},
			"proxy":   NewSSHProtocolServer(),
		},
		GRPCServer: plugin.DefaultGRPCServer,
	})
}
