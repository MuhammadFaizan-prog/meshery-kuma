package kuma

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/layer5io/meshery-adapter-library/adapter"
	adapterconfig "github.com/layer5io/meshery-adapter-library/config"
	"github.com/layer5io/meshery-adapter-library/meshes"
	"github.com/layer5io/meshery-adapter-library/status"
	internalconfig "github.com/layer5io/meshery-kuma/internal/config"
	"github.com/layer5io/meshkit/logger"
	"github.com/layer5io/meshkit/utils/events"
)

// fixedOperations is a config that only holds the operations.
type fixedOperations struct {
	adapterconfig.Handler
	operations adapter.Operations
}

func (f fixedOperations) GetObject(_ string, result interface{}) error {
	*result.(*adapter.Operations) = f.operations
	return nil
}

// When GitHub cannot be reached at startup there is no version to install. That
// used to crash the whole adapter instead of failing the one operation.
func TestApplyOperationWithoutVersions(t *testing.T) {
	log, err := logger.New("kuma test", logger.Options{Format: logger.SyslogLogFormat})
	if err != nil {
		t.Fatal(err)
	}
	for _, isDel := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete=%t", isDel), func(t *testing.T) {
			streamer := events.NewEventStreamer()
			received := make(chan interface{}, 1)
			streamer.Subscribe(received)
			want := "Error while " + status.Installing + " Kuma service mesh"
			if isDel {
				want = "Error while " + status.Removing + " Kuma service mesh"
			}
			kuma := &Kuma{Adapter: adapter.Adapter{
				Config: fixedOperations{operations: adapter.Operations{
					internalconfig.KumaOperation: &adapter.Operation{Versions: []adapter.Version{}},
				}},
				Log:           log,
				EventStreamer: streamer,
			}}

			if err := kuma.ApplyOperation(context.Background(), adapter.OperationRequest{OperationName: internalconfig.KumaOperation, IsDeleteOperation: isDel}); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-received:
				event, ok := got.(*meshes.EventsResponse)
				if !ok {
					t.Fatalf("unexpected event %T", got)
				}
				if event.Summary != want {
					t.Errorf("summary = %q, want %q", event.Summary, want)
				}
				if event.ErrorCode != ErrFetchKumaVersionsCode {
					t.Errorf("error code = %q, want %q", event.ErrorCode, ErrFetchKumaVersionsCode)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("no event received")
			}
		})
	}
}

func TestKumaVersionIsTheFirstOne(t *testing.T) {
	version, err := kumaVersion(adapter.Operations{
		internalconfig.KumaOperation: &adapter.Operation{Versions: []adapter.Version{"2.9.3", "2.8.4"}},
	})
	if err != nil || version != "2.9.3" {
		t.Errorf("kumaVersion = %q, %v, want 2.9.3", version, err)
	}
}
