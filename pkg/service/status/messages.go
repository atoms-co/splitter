package status

import (
	"go.atoms.co/lib/encoding/protox"
	"go.atoms.co/lib/net/session/go/session"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

// StatusRequest identifies the service whose status the worker wants to look up.
type StatusRequest struct {
	pb *splitterprivatepb.StatusRequest
}

func NewStatusRequest(service model.QualifiedServiceName) StatusRequest {
	return WrapStatusRequest(&splitterprivatepb.StatusRequest{Service: service.ToProto()})
}

func WrapStatusRequest(pb *splitterprivatepb.StatusRequest) StatusRequest {
	return StatusRequest{pb: pb}
}

func UnwrapStatusRequest(request StatusRequest) *splitterprivatepb.StatusRequest {
	return request.pb
}

func (r StatusRequest) Service() (model.QualifiedServiceName, error) {
	return model.ParseQualifiedServiceName(r.pb.GetService())
}

// StatusMessage carries a session message, service status, or status request.
type StatusMessage struct {
	pb *splitterprivatepb.StatusMessage
}

func WrapStatusMessage(pb *splitterprivatepb.StatusMessage) StatusMessage {
	return StatusMessage{pb: pb}
}

func UnwrapStatusMessage(m StatusMessage) *splitterprivatepb.StatusMessage {
	return m.pb
}

func NewStatusSessionMessage(m session.Message) StatusMessage {
	return WrapStatusMessage(&splitterprivatepb.StatusMessage{
		Msg: &splitterprivatepb.StatusMessage_Session{Session: session.UnwrapMessage(m)},
	})
}

func (m StatusMessage) IsSession() bool {
	return m.pb.GetSession() != nil
}

func (m StatusMessage) Session() (session.Message, bool) {
	return session.WrapMessage(m.pb.GetSession()), m.IsSession()
}

func NewStatusMessage(status core.ServiceStatus) StatusMessage {
	return WrapStatusMessage(&splitterprivatepb.StatusMessage{
		Msg: &splitterprivatepb.StatusMessage_Status{Status: core.UnwrapServiceStatus(status)},
	})
}

func NewStatusRequestMessage(request StatusRequest) StatusMessage {
	return WrapStatusMessage(&splitterprivatepb.StatusMessage{
		Msg: &splitterprivatepb.StatusMessage_Request{
			Request: UnwrapStatusRequest(request),
		},
	})
}

func (m StatusMessage) IsRequest() bool {
	return m.pb.GetRequest() != nil
}

func (m StatusMessage) Request() StatusRequest {
	return WrapStatusRequest(m.pb.GetRequest())
}

func (m StatusMessage) IsStatus() bool {
	return m.pb.GetStatus() != nil
}

func (m StatusMessage) Type() string {
	switch {
	case m.IsSession():
		return "session"
	case m.IsRequest():
		return "request"
	case m.IsStatus():
		return "status"
	default:
		return "unknown"
	}
}

func (m StatusMessage) Status() core.ServiceStatus {
	return core.WrapServiceStatus(m.pb.GetStatus())
}

func (m StatusMessage) String() string {
	return protox.MarshalTextString(m.pb)
}
