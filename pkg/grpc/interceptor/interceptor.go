package interceptor

import (
	"context"
	"github.com/dhK98/m_agent_pModel/pkg/appData"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// CommonUnaryInterceptor - Unary interceptor
func CommonUnaryInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	hostname := appData.GetHostname()
	ip := appData.GetIP()
	err := grpc.SetHeader(ctx, metadata.Pairs("hostname", hostname))
	err = grpc.SetHeader(ctx, metadata.Pairs("ip", ip))
	if err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// CommonStreamInterceptor - Stream interceptor
func CommonStreamInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {

	hostname := appData.GetHostname()
	ip := appData.GetIP()
	if err := ss.SendHeader(metadata.Pairs("hostname", hostname)); err != nil {
		return err
	}
	if err := grpc.SetHeader(ss.Context(), metadata.Pairs("ip", ip)); err != nil {
	}
	return handler(srv, ss)
}
