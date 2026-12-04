package cmd

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	gohclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/spf13/cobra"

	"go.atoms.co/iox"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/service/metricsx"
	"go.atoms.co/lib/service/pprofx"
	"go.atoms.co/lib/signalx"

	"go.atoms.co/splitter/pkg/cluster"
	"go.atoms.co/splitter/pkg/server"
	"go.atoms.co/splitter/pkg/service/leader"
	"go.atoms.co/splitter/pkg/service/status"
	raftstorage "go.atoms.co/splitter/pkg/storage/raft"
	statusstorage "go.atoms.co/splitter/pkg/storage/raft/status"
	"go.atoms.co/splitter/pkg/util/hclog"
)

func makeStartCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start Splitter server",
		Args:  cobra.NoArgs,
	}

	dataPath := cmd.PersistentFlags().String("data_path", "/data", "Data path")
	statusDataPath := cmd.PersistentFlags().String("status_data_path", "/status_data", "Status data path")
	port := cmd.PersistentFlags().Int("port", 50051, "Grpc server port")
	healthPort := cmd.PersistentFlags().Int("health_port", 8081, "Http port for health check traffic")
	fastActivation := cmd.PersistentFlags().Bool("fast_activation", false, "Fast Leader/Coordinator activation for testing")

	splitterServer := cmd.PersistentFlags().String("splitter_server", "", "Server address used by Splitter")
	splitterPort := cmd.PersistentFlags().Int("splitter_port", 50052, "Grpc server port for pod-to-pod traffic")

	raftID := cmd.PersistentFlags().String("raft_id", string(location.NewFromEnv().Node), "Node id used by Raft")
	raftServer := cmd.PersistentFlags().String("raft_server", "", "Server address used by Raft")
	raftPort := cmd.PersistentFlags().Int("raft_port", 50053, "Tcp port for raft traffic")
	raftFastBootstrap := cmd.PersistentFlags().Bool("raft_fast_bootstrap", false, "Fast Raft bootstrap for testing")
	raftJoinPeers := cmd.PersistentFlags().StringSlice("raft_join_peers", []string{}, "Raft peers to join including self")
	raftSnapshotThreshold := cmd.PersistentFlags().Uint64("raft_snapshot_threshold", raft.DefaultConfig().SnapshotThreshold, "Number of outstanding Raft logs required before taking a snapshot")

	statusEnabled := cmd.PersistentFlags().Bool("status_raft_enabled", false, "Start the independent service status Raft group")
	statusRaftPort := cmd.PersistentFlags().Int("status_raft_port", 1054, "Dedicated status raft TCP port")
	statusRpcPort := cmd.PersistentFlags().Int("status_rpc_port", 1055, "Dedicated TCP port for status rpc")
	statusSnapshotThreshold := cmd.PersistentFlags().Uint64("status_raft_snapshot_threshold", raft.DefaultConfig().SnapshotThreshold, "Status raft snapshot threshold")

	cmd.Run = func(cmd *cobra.Command, args []string) {
		ctx := context.Background()
		quit := iox.NewAsyncCloser()
		wctx, cancel := contextx.WithQuitCancel(ctx, quit.Closed())
		defer cancel()

		// (1) Initialize

		metricsx.Init(ctx, "splitter")
		go pprofx.Start(ctx)

		hclogger := hclog.New(ctx, "", log.SevDebug)
		loc := location.NewFromEnv()

		// (2) Start raft groups
		// (2.1) Setup status raft group and server
		var statusServer *server.StatusServer
		serverOpts := []server.Option{server.WithFastActivation(*fastActivation)}
		if *statusEnabled {
			statusFSM := statusstorage.NewFSM()
			statusRaftAddress, err := replacePort(*raftServer, *statusRaftPort)
			if err != nil {
				log.Fatalf(ctx, "Invalid status raft server: %v", err)
			}

			var peers []string
			for _, peer := range *raftJoinPeers {
				endpoint, err := replacePort(peer, *statusRpcPort)
				if err != nil {
					log.Fatalf(ctx, "Invalid status peer %v: %v", peer, err)
				}
				peers = append(peers, endpoint)
			}

			statusRaft, cluster, statusDirectives, err := setupRaft(statusFSM, *statusDataPath, *raftID, statusRaftAddress, *statusRaftPort, *statusRpcPort, peers, *statusSnapshotThreshold, *raftFastBootstrap, hclogger, cluster.WithClusterGroup(cluster.StatusRaftGroup))
			if err != nil {
				log.Fatalf(ctx, "Failed to setup status raft: %v", err)
			}

			statusStorage := statusstorage.NewStorage(raft.ServerID(*raftID), statusRaft, statusFSM)

			// (3.2) Initialize status Server components and Server
			statusManager := status.NewManager(statusDirectives, func(ctx context.Context) (iox.AsyncCloser, status.Proxy) {
				ret := status.NewLeader(ctx, statusStorage)
				return ret, ret
			})

			statusServer = server.NewStatusServer(loc, statusManager, cluster)

			serverOpts = append(serverOpts, server.WithStastusManager(statusManager))
		}

		// (2.2) Setup main raft group and server
		fsm := raftstorage.NewFSM()
		r, c, d, err := setupRaft(fsm, *dataPath, *raftID, *raftServer, *raftPort, *splitterPort, *raftJoinPeers, *raftSnapshotThreshold, *raftFastBootstrap, hclogger, cluster.WithClusterGroup(cluster.MainRaftGroup))
		if err != nil {
			log.Fatalf(ctx, "Failed to setup main raft: %v", err)
		}

		storage := raftstorage.New(raft.ServerID(*raftID), r, fsm)

		var lopts []leader.Option
		if *fastActivation {
			lopts = append(lopts, leader.WithFastActivation())
		}
		manager := leader.NewManager(d, func(ctx context.Context) (iox.AsyncCloser, leader.Proxy) {
			ret := leader.New(ctx, loc, storage, lopts...)
			return ret, ret
		})

		// TODO: pass status manager to main server so that the coordinators could join status server
		s := server.New(wctx, loc, *splitterServer, c, manager, serverOpts...)

		// (3) Start servers
		// (3.1) Start main server
		var wg sync.WaitGroup
		wg.Go(func() {
			defer quit.Close()

			listener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%v", *port))
			if err != nil {
				log.Errorf(ctx, "failed to open port %v: %v", *port, err)
				return
			}
			log.Infof(ctx, "Serving public traffic on port %d", *port)
			if err := s.Serve(wctx, listener); err != nil {
				log.Errorf(ctx, "Server exited: %v", err)
			}
		})

		wg.Go(func() {
			defer quit.Close()

			listener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%v", *splitterPort))
			if err != nil {
				log.Errorf(ctx, "failed to open port %v: %v", *splitterPort, err)
				return
			}
			log.Infof(ctx, "Serving internal traffic on port %d", *splitterPort)
			if err := s.ServeInternal(wctx, listener); err != nil {
				log.Errorf(ctx, "Server exited: %v", err)
			}
		})

		// (3.2) Start status server
		if *statusEnabled {
			bindAddress := fmt.Sprintf("0.0.0.0:%d", *statusRpcPort)
			listener, err := net.Listen("tcp", bindAddress)
			if err != nil {
				log.Fatalf(ctx, "Failed to open status port %d: %v", *statusRpcPort, err)
			}

			wg.Go(func() {
				timer := time.NewTimer(10 * time.Second)
				timer.Stop()
				defer timer.Stop()

				for {
					if listener != nil {
						log.Infof(ctx, "Serving internal status traffic on port %d", *statusRpcPort)
						if err := statusServer.ServeInternal(wctx, listener); err != nil {
							log.Errorf(ctx, "Status server exited: %v", err)
						}
					}

					timer.Reset(10 * time.Second)
					select {
					case <-wctx.Done():
						return
					case <-timer.C:
					}

					listener, err = net.Listen("tcp", bindAddress)
					if err != nil {
						log.Errorf(ctx, "Failed to reopen status port %d: %v", *statusRpcPort, err)
					}
				}
			})
		}

		// (4) Wait for termination
		go func() {
			defer quit.Close()

			sig := <-signalx.InterruptChan()
			log.Infof(ctx, "Received '%v' signal. Exiting", sig)
		}()

		// (5) Start health check after server components initialized

		go startHealthCheck(wctx, *healthPort)

		<-quit.Closed()
		cancel()

		log.Infof(ctx, "Shutting down. Exiting in 20s.")

		time.AfterFunc(20*time.Second, func() {
			log.Exitf(ctx, "Exited forcefully")
		})

		s.Shutdown(ctx, 20*time.Second)
		if statusServer != nil {
			statusServer.Shutdown(ctx, 20*time.Second)
		}
		wg.Wait()

		log.Infof(ctx, "Exited")
	}

	return cmd
}

func replacePort(address string, port int) (string, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, fmt.Sprint(port)), nil
}

func setupRaft(fsm raft.FSM, dataPath string, raftID string, serverAddress string, raftPort int, rpcPort int, peers []string, raftSnapshotThreshold uint64, raftFastBootstrap bool, logger gohclog.Logger, opts ...cluster.Option) (*raft.Raft, cluster.Cluster, <-chan leader.Directive, error) {
	// (1) Initialize data dir
	baseDir := filepath.Join(dataPath, raftID)
	if _, err := os.Stat(baseDir); os.IsNotExist(err) {
		if err := os.Mkdir(baseDir, 0700); err != nil {
			return nil, nil, nil, fmt.Errorf("Failed to make base raft path: %v", err)
		}
	}

	// (2) Set up raft node

	ldb, err := boltdb.NewBoltStore(filepath.Join(baseDir, "logs.dat"))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create boltdb log store: %v", err)
	}

	logCache, err := raft.NewLogCache(64, ldb)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create raft log cache: %v", err)
	}

	sdb, err := boltdb.NewBoltStore(filepath.Join(baseDir, "stable.dat"))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create boltdb stable store: %v", err)
	}

	fss, err := raft.NewFileSnapshotStore(baseDir, 3, os.Stderr)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create file snapshot store: %v", err)
	}

	bindAddr := fmt.Sprintf("0.0.0.0:%v", raftPort)

	tcpAddr, err := net.ResolveTCPAddr("tcp", serverAddress)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to resolve TCP addr: %v", err)
	}

	// MsgpackUseNewTimeFormat=true https://github.com/hashicorp/raft/releases/tag/v1.6.0. Needed since we run go-msgpack v1+
	config := &raft.NetworkTransportConfig{MaxPool: 9, Timeout: 10 * time.Second, Logger: logger, MsgpackUseNewTimeFormat: true}
	trans, err := raft.NewTCPTransportWithConfig(bindAddr, tcpAddr, config)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to setup raft tcp transport: %v", err)
	}

	raftConf := raft.DefaultConfig()
	raftConf.LocalID = raft.ServerID(raftID)
	raftConf.Logger = logger
	raftConf.SnapshotThreshold = raftSnapshotThreshold

	r, err := raft.NewRaft(raftConf, fsm, logCache, sdb, fss, trans)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create raft instance: %v", err)
	}

	if raftFastBootstrap {
		opts = append(opts, cluster.WithFastBootstrap())
	}
	c, directives := cluster.New(raft.ServerID(raftID), raft.ServerAddress(serverAddress), r, ldb, sdb, trans, peers, rpcPort, opts...)
	return r, c, directives, nil
}
