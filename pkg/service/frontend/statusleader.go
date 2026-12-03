package frontend

import (
	"context"
	"fmt"

	"go.atoms.co/iox"
	"go.atoms.co/lib/chanx"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/net/grpcx"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/service/status"
)

type StatusLeaderService struct {
	splitterprivatepb.UnimplementedStatusLeaderServiceServer
	self  location.Instance
	proxy status.Proxy
}

func NewStatusLeaderService(loc location.Location, proxy status.Proxy) *StatusLeaderService {
	return &StatusLeaderService{
		self:  location.NewNamedInstance("statusLeaderProxy", loc),
		proxy: proxy,
	}
}

func (l *StatusLeaderService) Join(server splitterprivatepb.StatusLeaderService_JoinServer) error {
	quit := iox.NewAsyncCloser()
	defer quit.Close()

	wctx, cancel := contextx.WithQuitCancel(server.Context(), quit.Closed())
	defer cancel()

	err := grpcx.Receive(wctx, server, func(ctx context.Context, in <-chan *splitterprivatepb.StatusJoinMessage) (<-chan *splitterprivatepb.StatusJoinMessage, error) {
		// Read session initialization message
		establish, err := session.ReadEstablish(in, func(m *splitterprivatepb.StatusJoinMessage) (session.Message, bool) {
			return status.WrapStatusJoinMessage(m).Session()
		})
		if err != nil {
			return nil, fmt.Errorf("establish status session: %v: %w", err, model.ErrInvalid)
		}

		log.Infof(ctx, "Received status establish for sid %v, (client: %v -> self: %v)", establish.ID, establish.Client, l.self)

		sess, out, established := session.NewServer(ctx, l.self, establish)
		iox.WhenClosed(sess, quit)

		ch := chanx.MapIf(in, func(pb *splitterprivatepb.StatusJoinMessage) (status.StatusMessage, bool) {
			m := status.WrapStatusJoinMessage(pb)
			if message, ok := m.Session(); ok {
				sess.Observe(ctx, message)
				return status.StatusMessage{}, false
			}
			return m.Status()
		})

		// Send established message to the coordinator
		if err := server.Send(status.UnwrapStatusJoinMessage(status.NewStatusJoinSessionMessage(established))); err != nil {
			return nil, fmt.Errorf("send status session established: %w", err)
		}

		resp, err := l.proxy.Join(ctx, establish.ID, ch)
		if err != nil {
			if !model.IsOwnershipError(err) {
				log.Warnf(ctx, "Status join from %v rejected: %v", establish, err)
			}
			return nil, err
		}

		joined := session.Receive(sess, chanx.Map(resp, status.NewStatusJoinStatusMessage), out, status.NewStatusJoinSessionMessage)
		return chanx.Map(joined, status.UnwrapStatusJoinMessage), nil
	})
	return model.ToGRPCError(err)
}
