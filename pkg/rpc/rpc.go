// Package rpc defines the Payments gRPC service. Messages are JSON-encoded
// ("application/grpc+json") so the project builds without protoc; Envoy
// routes it exactly like any other gRPC traffic.
package rpc

import (
	"context"
	"encoding/json"

	"github.com/example/payments-platform/pkg/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return "json" }
func init()                                       { encoding.RegisterCodec(jsonCodec{}) }

const (
	ServiceName = "payments.v1.Payments"
	pathCreate  = "/" + ServiceName + "/CreatePayment"
	pathGet     = "/" + ServiceName + "/GetPayment"
)

type PaymentsServer interface {
	CreatePayment(context.Context, *model.CreatePaymentRequest) (*model.Payment, error)
	GetPayment(context.Context, *model.GetPaymentRequest) (*model.Payment, error)
}

func Register(s grpc.ServiceRegistrar, srv PaymentsServer) { s.RegisterService(&desc, srv) }

var desc = grpc.ServiceDesc{
	ServiceName: ServiceName,
	HandlerType: (*PaymentsServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "CreatePayment", Handler: func(srv any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
			in := new(model.CreatePaymentRequest)
			if err := dec(in); err != nil {
				return nil, err
			}
			if ic == nil {
				return srv.(PaymentsServer).CreatePayment(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: pathCreate}
			return ic(ctx, in, info, func(ctx context.Context, req any) (any, error) {
				return srv.(PaymentsServer).CreatePayment(ctx, req.(*model.CreatePaymentRequest))
			})
		}},
		{MethodName: "GetPayment", Handler: func(srv any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
			in := new(model.GetPaymentRequest)
			if err := dec(in); err != nil {
				return nil, err
			}
			if ic == nil {
				return srv.(PaymentsServer).GetPayment(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: pathGet}
			return ic(ctx, in, info, func(ctx context.Context, req any) (any, error) {
				return srv.(PaymentsServer).GetPayment(ctx, req.(*model.GetPaymentRequest))
			})
		}},
	},
	Metadata: "payments.v1",
}

// Client calls the Payments service (normally through Envoy).
type Client struct{ cc grpc.ClientConnInterface }

func NewClient(cc grpc.ClientConnInterface) *Client { return &Client{cc} }

func (c *Client) CreatePayment(ctx context.Context, in *model.CreatePaymentRequest) (*model.Payment, error) {
	out := new(model.Payment)
	if err := c.cc.Invoke(ctx, pathCreate, in, out, grpc.CallContentSubtype("json")); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) GetPayment(ctx context.Context, in *model.GetPaymentRequest) (*model.Payment, error) {
	out := new(model.Payment)
	if err := c.cc.Invoke(ctx, pathGet, in, out, grpc.CallContentSubtype("json")); err != nil {
		return nil, err
	}
	return out, nil
}
