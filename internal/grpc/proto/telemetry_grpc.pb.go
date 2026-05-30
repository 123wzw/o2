package telemetry

import (
	context "context"
	grpc "google.golang.org/grpc"
)

const (
	TelemetryService_SendAggregatedData_FullMethodName   = "/telemetry.TelemetryService/SendAggregatedData"
	TelemetryService_StreamAggregatedData_FullMethodName = "/telemetry.TelemetryService/StreamAggregatedData"
)

type TelemetryServiceClient interface {
	SendAggregatedData(ctx context.Context, in *AggregatedDataRequest, opts ...grpc.CallOption) (*AggregatedDataResponse, error)
	StreamAggregatedData(ctx context.Context, opts ...grpc.CallOption) (TelemetryService_StreamAggregatedDataClient, error)
}

type telemetryServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewTelemetryServiceClient(cc grpc.ClientConnInterface) TelemetryServiceClient {
	return &telemetryServiceClient{cc}
}

func (c *telemetryServiceClient) SendAggregatedData(ctx context.Context, in *AggregatedDataRequest, opts ...grpc.CallOption) (*AggregatedDataResponse, error) {
	out := new(AggregatedDataResponse)
	err := c.cc.Invoke(ctx, TelemetryService_SendAggregatedData_FullMethodName, in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *telemetryServiceClient) StreamAggregatedData(ctx context.Context, opts ...grpc.CallOption) (TelemetryService_StreamAggregatedDataClient, error) {
	stream, err := c.cc.NewStream(ctx, &TelemetryService_ServiceDesc.Streams[0], TelemetryService_StreamAggregatedData_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	x := &telemetryServiceStreamAggregatedDataClient{stream}
	return x, nil
}

type TelemetryService_StreamAggregatedDataClient interface {
	Send(*AggregatedDataRequest) error
	CloseAndRecv() (*StreamResponse, error)
	grpc.ClientStream
}

type telemetryServiceStreamAggregatedDataClient struct {
	grpc.ClientStream
}

func (x *telemetryServiceStreamAggregatedDataClient) Send(m *AggregatedDataRequest) error {
	return x.ClientStream.SendMsg(m)
}

func (x *telemetryServiceStreamAggregatedDataClient) CloseAndRecv() (*StreamResponse, error) {
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	m := new(StreamResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

type TelemetryServiceServer interface {
	SendAggregatedData(context.Context, *AggregatedDataRequest) (*AggregatedDataResponse, error)
	StreamAggregatedData(TelemetryService_StreamAggregatedDataServer) error
}

type UnimplementedTelemetryServiceServer struct{}

func (UnimplementedTelemetryServiceServer) SendAggregatedData(context.Context, *AggregatedDataRequest) (*AggregatedDataResponse, error) {
	return nil, nil
}

func (UnimplementedTelemetryServiceServer) StreamAggregatedData(TelemetryService_StreamAggregatedDataServer) error {
	return nil
}

type TelemetryService_StreamAggregatedDataServer interface {
	SendAndClose(*StreamResponse) error
	Recv() (*AggregatedDataRequest, error)
	grpc.ServerStream
}

type telemetryServiceStreamAggregatedDataServer struct {
	grpc.ServerStream
}

func (x *telemetryServiceStreamAggregatedDataServer) SendAndClose(m *StreamResponse) error {
	return x.ServerStream.SendMsg(m)
}

func (x *telemetryServiceStreamAggregatedDataServer) Recv() (*AggregatedDataRequest, error) {
	m := new(AggregatedDataRequest)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func RegisterTelemetryServiceServer(s grpc.ServiceRegistrar, srv TelemetryServiceServer) {
	s.RegisterService(&TelemetryService_ServiceDesc, srv)
}

var TelemetryService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "telemetry.TelemetryService",
	HandlerType: (*TelemetryServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "SendAggregatedData",
			Handler: _TelemetryService_SendAggregatedData_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "StreamAggregatedData",
			Handler:       _TelemetryService_StreamAggregatedData_Handler,
			ClientStreams: true,
		},
	},
	Metadata: "telemetry.proto",
}

func _TelemetryService_SendAggregatedData_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AggregatedDataRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(TelemetryServiceServer).SendAggregatedData(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: TelemetryService_SendAggregatedData_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(TelemetryServiceServer).SendAggregatedData(ctx, req.(*AggregatedDataRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _TelemetryService_StreamAggregatedData_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(TelemetryServiceServer).StreamAggregatedData(&telemetryServiceStreamAggregatedDataServer{stream})
}
