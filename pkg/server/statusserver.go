package server

import (
	"context"
	"net"
	"sync"
	"time"

	"go.uber.org/multierr"
	"google.golang.org/grpc"

	"go.atoms.co/lib/log"
	"go.atoms.co/lib/net/grpcx"
	"go.atoms.co/lib/net/location/go/location"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/cluster"
	"go.atoms.co/splitter/pkg/service/frontend"
	"go.atoms.co/splitter/pkg/service/status"
)

type StatusServer struct {
	loc     location.Location
	manager status.Manager
	cluster cluster.Cluster
}

func NewStatusServer(loc location.Location, manager status.Manager, cluster cluster.Cluster) *StatusServer {
	return &StatusServer{loc: loc, manager: manager, cluster: cluster}
}

// ServeInternal starts the internal grpc server on the given port. Blocking.
func (s *StatusServer) ServeInternal(ctx context.Context, listeners ...net.Listener) error {
	statusLeaderService := frontend.NewStatusLeaderService(s.loc, s.manager)
	clusterService := frontend.NewClusterService(s.cluster)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	gs := grpc.NewServer(grpcServerOptions...)
	defer gs.Stop()

	splitterprivatepb.RegisterStatusLeaderServiceServer(gs, statusLeaderService)
	splitterprivatepb.RegisterClusterServiceServer(gs, clusterService)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var merr error
	for _, l := range listeners {
		listener := l
		wg.Go(func() {
			err := grpcx.Serve(ctx, gs, listener)
			mu.Lock()
			defer mu.Unlock()
			merr = multierr.Append(merr, err)
			// If one listener has died, signal the others to close as well
			for _, l2 := range listeners {
				if l2 == listener {
					continue
				}
				merr = multierr.Append(merr, l2.Close())
			}
		})
	}

	wg.Wait()
	return merr
}

// Shutdown drains the status Raft group and its leader manager.
func (s *StatusServer) Shutdown(ctx context.Context, timeout time.Duration) {
	log.Infof(ctx, "Shutting down StatusServer")
	now := time.Now()

	clusterTimeout := time.NewTimer(timeout)
	defer clusterTimeout.Stop()

	s.cluster.Drain(timeout)
	select {
	case <-s.cluster.Closed():
		log.Infof(ctx, "Successfully drained status RAFT cluster in %v", time.Since(now))
	case <-clusterTimeout.C:
		log.Warnf(ctx, "Timeout shutting down status RAFT cluster in %v", time.Since(now))
	}

	mgrTimeout := time.NewTimer(timeout)
	defer mgrTimeout.Stop()
	s.manager.Drain(timeout)
	select {
	case <-s.manager.Closed():
		log.Infof(ctx, "Successfully closed status leader manager in %v", time.Since(now))
	case <-mgrTimeout.C:
		log.Warnf(ctx, "Timeout shutting down status leader manager in %v", time.Since(now))
	}
}
