package status

import (
	"go.atoms.co/lib/encoding/protox"
	"go.atoms.co/lib/net/session/go/session"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

// StatusJoinMessage carries session messages or status messages.
type StatusJoinMessage struct {
	pb *splitterprivatepb.StatusJoinMessage
}

func WrapStatusJoinMessage(pb *splitterprivatepb.StatusJoinMessage) StatusJoinMessage {
	return StatusJoinMessage{pb: pb}
}

func UnwrapStatusJoinMessage(m StatusJoinMessage) *splitterprivatepb.StatusJoinMessage {
	return m.pb
}

func NewStatusJoinSessionMessage(m session.Message) StatusJoinMessage {
	return WrapStatusJoinMessage(&splitterprivatepb.StatusJoinMessage{
		Msg: &splitterprivatepb.StatusJoinMessage_Session{
			Session: session.UnwrapMessage(m),
		},
	})
}

func NewStatusJoinStatusMessage(m StatusMessage) StatusJoinMessage {
	return WrapStatusJoinMessage(&splitterprivatepb.StatusJoinMessage{
		Msg: &splitterprivatepb.StatusJoinMessage_Status{
			Status: UnwrapStatusMessage(m),
		},
	})
}

func (m StatusJoinMessage) IsSession() bool {
	return m.pb.GetSession() != nil
}

func (m StatusJoinMessage) Session() (session.Message, bool) {
	return session.WrapMessage(m.pb.GetSession()), m.IsSession()
}

func (m StatusJoinMessage) IsStatus() bool {
	return m.pb.GetStatus() != nil
}

func (m StatusJoinMessage) Status() (StatusMessage, bool) {
	return WrapStatusMessage(m.pb.GetStatus()), m.IsStatus()
}

func (m StatusJoinMessage) Type() string {
	switch {
	case m.IsSession():
		return "session"
	case m.IsStatus():
		return "status"
	default:
		return "unknown"
	}
}

func (m StatusJoinMessage) String() string {
	return protox.MarshalTextString(m.pb)
}

// StatusMessage carries service registration or a whole service status.
type StatusMessage struct {
	pb *splitterprivatepb.StatusMessage
}

func WrapStatusMessage(pb *splitterprivatepb.StatusMessage) StatusMessage {
	return StatusMessage{pb: pb}
}

func UnwrapStatusMessage(m StatusMessage) *splitterprivatepb.StatusMessage {
	return m.pb
}

func NewStatusMessage(status core.ServiceStatus) StatusMessage {
	return WrapStatusMessage(&splitterprivatepb.StatusMessage{
		Msg: &splitterprivatepb.StatusMessage_Status{Status: core.UnwrapServiceStatus(status)},
	})
}

func NewStatusRegisterMessage(service model.QualifiedServiceName) StatusMessage {
	return WrapStatusMessage(&splitterprivatepb.StatusMessage{
		Msg: &splitterprivatepb.StatusMessage_Register{Register: service.ToProto()},
	})
}

func (m StatusMessage) IsRegister() bool {
	return m.pb.GetRegister() != nil
}

func (m StatusMessage) Register() (model.QualifiedServiceName, bool) {
	service, err := model.ParseQualifiedServiceName(m.pb.GetRegister())
	return service, m.IsRegister() && err == nil
}

func (m StatusMessage) IsStatus() bool {
	_, ok := m.pb.GetMsg().(*splitterprivatepb.StatusMessage_Status)
	return ok
}

func (m StatusMessage) Type() string {
	switch {
	case m.IsRegister():
		return "register"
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
