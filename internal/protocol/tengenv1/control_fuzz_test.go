package tengenv1

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func FuzzAgentEnvelope(f *testing.F) {
	seed, err := proto.Marshal(&ConnectRequest{Payload: &ConnectRequest_Heartbeat{Heartbeat: &Heartbeat{SentAtUnixNano: 1}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Fuzz(func(t *testing.T, data []byte) {
		var message ConnectRequest
		_ = proto.Unmarshal(data, &message)
	})
}
