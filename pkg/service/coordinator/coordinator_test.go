package coordinator

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.atoms.co/lib/chanx"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"
	"go.atoms.co/lib/testing/assertx"
	"go.atoms.co/lib/uuidx"
	"go.atoms.co/slicex"

	splitterpb "go.atoms.co/splitter/pb"
	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/allocation"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

const (
	tenant1  model.TenantName  = "tenant1"
	service1 model.ServiceName = "service1"
	domain1  model.DomainName  = "domain1"
	domain2  model.DomainName  = "domain2"
	domain3  model.DomainName  = "domain3"
)

var (
	serviceName = model.QualifiedServiceName{Tenant: tenant1, Service: service1}
	domainName  = model.QualifiedDomainName{Service: serviceName, Domain: domain1}
	domainName2 = model.QualifiedDomainName{Service: serviceName, Domain: domain2}
	domainName3 = model.QualifiedDomainName{Service: serviceName, Domain: domain3}
)

func newRegister(consumer model.Consumer, service model.QualifiedServiceName, domains []model.QualifiedDomainName, grants []model.Grant, opts ...model.Options) model.ConsumerMessage {
	options := model.NewOptions()
	if len(opts) > 0 {
		options = opts[0]
	}
	return model.NewRegister(consumer, service, domains, grants, options, model.NewConsumerMetadata())
}

func capacityLimitOptions(limit int) model.Options {
	return model.WrapOptions(&splitterpb.ClientMessage_Register_Options{
		CapacityLimit: uint64(limit),
	})
}

func newRegisterWithMetadata(consumer model.Consumer, service model.QualifiedServiceName, domains []model.QualifiedDomainName, grants []model.Grant, metadata model.ConsumerMetadata, opts ...model.Options) model.ConsumerMessage {
	options := model.NewOptions()
	if len(opts) > 0 {
		options = opts[0]
	}
	return model.NewRegister(consumer, service, domains, grants, options, metadata)
}

func registerMetadata(version string) model.ConsumerMetadata {
	return model.WrapConsumerMetadata(&splitterpb.ClientMessage_Register_Metadata{
		Version: version,
	})
}

func keyNameOptions(names ...model.DomainKeyName) model.Options {
	return model.WrapOptions(&splitterpb.ClientMessage_Register_Options{
		Names: slicex.Map(names, model.DomainKeyName.ToProto),
	})
}

func TestCoordinator_SingleConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join leader")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		assign := readFn(t, out, isAssign)
		assert.Len(t, assign.Grants(), 1)

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		in <- model.NewDeregister()

		revoke := readFn(t, out, isRevoke)
		assert.Len(t, revoke.Grants(), 1)
		assert.Equal(t, revoke.Grants()[0].State(), model.RevokedGrantState)

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)

		time.Sleep(20 * time.Second)

		// this checks a consumer is not resumed during the drain
		elements := assertx.Drain(out)
		assert.False(t, slices.ContainsFunc(elements, func(msg model.ConsumerMessage) bool { _, ok := isAssign(msg); return ok }), "consumer should not receive assign messages while draining")

		in <- model.NewReleased(revoke.Grants()[0])

		coord.Close()
		assertx.Closed(t, out)
	})
}

func TestCoordinator_TwoConsumers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(
					model.NewShardingPolicy(4)),
				model.WithDomainRegions("centralus"))),
		)
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)

		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil)

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer1 failed to join leader")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		for range 4 {
			assign := readFn(t, out, isAssign)
			assert.Len(t, assign.Grants(), 1)
		}

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 0)
		assert.Len(t, change.Assign().Assignments(), 1)

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err, "consumer2 failed to join leader")

		snapshot = readFn(t, out2, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 1)

		time.Sleep(15 * time.Second) // Loadbalancing interval

		revoke := readFn(t, out, isRevoke)
		assert.Len(t, revoke.Grants(), 1)

		allocate := readFn(t, out2, isAssign) // grant allocated to consumer2
		assert.Len(t, allocate.Grants(), 1)
		assert.Equal(t, model.AllocatedGrantState, allocate.Grants()[0].State())

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)
		assert.Len(t, change.Assign().Assignments(), 1)

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)
		assert.Len(t, change.Assign().Assignments(), 1)

		in <- model.NewReleased(revoke.Grants()[0]) // consumer1 releases grant

		promote := readFn(t, out2, isPromote) // grant activated for consumer2
		assert.Len(t, promote.Grants(), 1)
		assert.Equal(t, model.ActiveGrantState, promote.Grants()[0].State())

		time.Sleep(300 * time.Millisecond) // 2x Broadcast interval

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 1)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.ActiveGrantState)
		assert.Len(t, change.Assign().Assignments(), 0)

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 1)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.ActiveGrantState)
		assert.Len(t, change.Assign().Assignments(), 0)

		in <- model.NewDeregister()

		revoke1 := readFn(t, out, isRevoke)
		assert.Len(t, revoke1.Grants(), 3)

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 3)
		assert.Len(t, change.Assign().Assignments(), 1)

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 3)
		assert.Len(t, change.Assign().Assignments(), 1)

		in <- model.NewReleased(revoke1.Grants()...)

		time.Sleep(300 * time.Millisecond) // 2x Broadcast interval

		for range 3 {
			promote = readFn(t, out2, isPromote)
			assert.Len(t, promote.Grants(), 1)
		}

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 1)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 3)
		assert.Len(t, change.Assign().Assignments(), 0)

		in2 <- model.NewDeregister()

		revoke2 := readFn(t, out2, isRevoke)
		assert.Len(t, revoke2.Grants(), 4)

		coord.Close()
		assertx.Closed(t, out)
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_DisableLoadBalanceDuringDeploy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(4)))))
		require.NoError(t, err)

		coord, _ := setupWithServiceOperational(ctx, t, []model.Domain{domain}, model.NewServiceOperational(model.WithServiceOperationalLoadBalanceMode(model.LoadBalanceModeDisabledDuringDeployment)), WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegisterWithMetadata(w, serviceName, nil, nil, registerMetadata("generation-a"))

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err)

		readFn(t, out, isClusterSnapshot)
		for range 4 {
			require.Len(t, readFn(t, out, isAssign).Grants(), 1)
		}
		readFn(t, out, isClusterChange)

		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegisterWithMetadata(w2, serviceName, nil, nil, registerMetadata("generation-b"))

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err)
		readFn(t, out2, isClusterSnapshot)

		time.Sleep(15 * time.Second)

		for _, msg := range append(assertx.Drain(out), assertx.Drain(out2)...) {
			_, ok := isRevoke(msg)
			assert.False(t, ok, "load balance should not revoke grants during a multi-generation deploy")
		}

		coord.Close()
		assertx.Closed(t, out)
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_RestartRetainsPeerUntilOwnershipResolved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(2)))))
		require.NoError(t, err)

		consumerA := model.NewInstance(location.NewInstance(location.New("centralus", "pod-a")), "endpoint-a")
		consumerB := model.NewInstance(location.NewInstance(location.New("centralus", "pod-b")), "endpoint-b")

		tenant, err := model.NewTenant(tenant1, time.Now())
		require.NoError(t, err)
		service, err := model.NewService(serviceName, time.Now())
		require.NoError(t, err)
		state := core.NewState(model.NewTenantInfo(tenant, 1, time.Now()), []model.ServiceInfoEx{model.NewServiceInfoEx(model.NewServiceInfo(service, 1, time.Now()), []model.Domain{domain})}, nil, nil)

		coordinatorC1, _ := New(ctx, location.New("centralus", "splitter-c1"), serviceName, state, make(chan core.Update), WithFastActivation())
		<-coordinatorC1.Initialized().Closed()

		inA := make(chan model.ConsumerMessage, 10)
		inA <- newRegister(consumerA, serviceName, nil, nil)
		outA, err := coordinatorC1.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter-1")), inA)
		require.NoError(t, err)

		clientCluster := model.NewClusterMap(model.NewClusterID(consumerA.Instance(), time.Now()), nil)
		clusterMessage := readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)
		require.Len(t, readFn(t, outA, isAssign).Grants(), 1)
		require.Len(t, readFn(t, outA, isAssign).Grants(), 1)
		clusterMessage = readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)

		inB := make(chan model.ConsumerMessage, 10)
		inB <- newRegister(consumerB, serviceName, nil, nil)
		outB, err := coordinatorC1.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter-1")), inB)
		require.NoError(t, err)
		readFn(t, outB, isClusterSnapshot)
		clusterMessage = readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)

		time.Sleep(15 * time.Second)

		revoke := readFn(t, outA, isRevoke)
		require.Len(t, revoke.Grants(), 1)
		require.Len(t, readFn(t, outB, isAssign).Grants(), 1)
		clusterMessage = readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)

		inA <- model.NewReleased(revoke.Grants()...)
		require.Len(t, readFn(t, outB, isPromote).Grants(), 1)
		time.Sleep(300 * time.Millisecond)
		clusterMessage = readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)

		_, grantsA, ok := clientCluster.Consumer(consumerA.ID())
		require.True(t, ok)
		require.Len(t, grantsA, 1)
		_, grantsB, ok := clientCluster.Consumer(consumerB.ID())
		require.True(t, ok)
		require.Len(t, grantsB, 1)
		require.Equal(t, model.ActiveGrantState, grantsB[0].State())

		formerBKey := model.QualifiedDomainKey{Domain: domainName, Key: model.DomainKey{Key: grantsB[0].Shard().From.Inc()}}
		owner, grant, ok := clientCluster.Lookup(formerBKey)
		require.True(t, ok)
		require.Equal(t, consumerB.ID(), owner.ID())
		require.Equal(t, grantsB[0].ID(), grant.ID())
		c1Origin := clientCluster.ID().Origin.ID()

		coordinatorC1.Close()
		assertx.Closed(t, outA)
		assertx.Closed(t, outB)

		returning := []model.Grant{model.NewGrant(grantsA[0].ID(), grantsA[0].Shard(), grantsA[0].State(), time.Now().Add(time.Minute), time.Now())}
		coordinatorC2, _ := New(ctx, location.New("centralus", "splitter-c2"), serviceName, state, make(chan core.Update), WithFastActivation())
		<-coordinatorC2.Initialized().Closed()
		defer coordinatorC2.Close()

		inA = make(chan model.ConsumerMessage, 10)
		inA <- newRegister(consumerA, serviceName, nil, returning)
		outA, err = coordinatorC2.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter-2")), inA)
		require.NoError(t, err)

		restartSnapshot := readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		snapshot, ok := restartSnapshot.Snapshot()
		require.True(t, ok)
		require.Empty(t, snapshot.Assignments())

		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, restartSnapshot)
		require.NoError(t, err)
		require.NotEqual(t, c1Origin, clientCluster.ID().Origin.ID())
		owner, grant, ok = clientCluster.Lookup(formerBKey)
		require.True(t, ok)
		require.Equal(t, consumerB.ID(), owner.ID())
		require.Equal(t, grantsB[0].ID(), grant.ID())

		clusterMessage = readFn(t, outA, model.ConsumerMessage.ClusterMessage)
		clientCluster, err = model.UpdateClusterMap(ctx, clientCluster, clusterMessage)
		require.NoError(t, err)
		owner, grant, ok = clientCluster.Lookup(formerBKey)
		require.True(t, ok)
		require.Equal(t, consumerA.ID(), owner.ID())
		require.NotEqual(t, grantsB[0].ID(), grant.ID())
		_, _, ok = clientCluster.Grant(grantsB[0].ID())
		require.False(t, ok)
	})
}

func TestCoordinator_TwoConsumers_IgnoreLoadBalanceUnitDomain2(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(
					model.NewShardingPolicy(1)),
				model.WithDomainRegions("centralus"))),
		)
		require.NoError(t, err)

		unit, err := model.NewDomain(domainName2, model.Unit, time.Now())
		require.NoError(t, err)
		unit2, err := model.NewDomain(domainName3, model.Unit, time.Now())
		require.NoError(t, err)

		// (1) Setup 1 regional domain "domain1" and 2 unit "domain1" + "domain2". 1 shard each.

		coord, _ := setup(ctx, t, []model.Domain{domain, unit, unit2}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)

		// (2) Connect w1. It should receive all shards

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer1 failed to join leader")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		for range 3 {
			assign := readFn(t, out, isAssign)
			assert.Len(t, assign.Grants(), 1)
		}

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Remove().Consumers(), 0)
		assert.Len(t, change.Unassign().Grants(), 0)
		assert.Len(t, change.Update().Grants(), 0)
		assert.Len(t, change.Assign().Assignments(), 1)

		// (3) Connect w2. Load-balance should move the regional domain shard. Unit should not move.

		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil)

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err, "consumer2 failed to join leader")

		snapshot = readFn(t, out2, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 1)

		time.Sleep(15 * time.Second) // Loadbalancing interval

		// Loadbalance generally prefers moving a heavy shard first. But it should not move Unit domains.

		revoke := readFn(t, out, isRevoke) // grant (domain1) revoked from consumer1
		assert.Len(t, revoke.Grants(), 1)
		assert.Equal(t, model.RevokedGrantState, revoke.Grants()[0].State())
		assert.Equal(t, domainName, revoke.Grants()[0].Shard().Domain)
		assert.Equal(t, model.Regional, revoke.Grants()[0].Shard().Type)

		allocate := readFn(t, out2, isAssign) // grant (domain1) allocated to consumer2
		assert.Len(t, allocate.Grants(), 1)
		assert.Equal(t, model.AllocatedGrantState, allocate.Grants()[0].State())
		assert.Equal(t, domainName, allocate.Grants()[0].Shard().Domain)
		assert.Equal(t, model.Regional, revoke.Grants()[0].Shard().Type)

		coord.Close()
		assertx.Closed(t, out)
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_CapacityLimitConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(model.NewShardingPolicy(4)),
				model.WithDomainRegions("centralus"),
			),
		))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil, capacityLimitOptions(1))

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join leader")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		assign := readFn(t, out, isAssign)
		assert.Len(t, assign.Grants(), 1)

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		in <- model.NewDeregister()

		revoke := readFn(t, out, isRevoke)
		assert.Len(t, revoke.Grants(), 1)
		assert.Equal(t, revoke.Grants()[0].State(), model.RevokedGrantState)

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)

		in <- model.NewReleased(revoke.Grants()[0])

		coord.Close()
		assertx.Closed(t, out)
	})
}

func TestCoordinator_NamedKeyConsumers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		names := []model.NamedDomainKey{
			{
				Name: "test",
				Key: model.DomainKey{
					Region: "centralus",
					Key:    model.MustParseKey("b188ea31-f889-4ce5-9fc9-77fda8ab5c83"),
				},
			},
			{
				Name: "test2",
				Key: model.DomainKey{
					Region: "northcentralus",
					Key:    model.MustParseKey("00000000-0000-0000-0000-000000000001"),
				},
			},
		}

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(model.NewShardingPolicy(4)),
				model.WithDomainRegions("centralus", "northcentralus"),
				model.WithDomainNamedKeys(names...),
			),
		))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		// Worker 1 joins for key "test"
		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil, keyNameOptions(model.DomainKeyName{
			Domain: domainName.Domain,
			Name:   "test",
		}))

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join leader")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		assign := readFn(t, out, isAssign)
		assert.Len(t, assign.Grants(), 1)

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		// Worker 2 joins for key "test2"
		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil, keyNameOptions(model.DomainKeyName{
			Domain: domainName.Domain,
			Name:   "test2",
		}))

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err, "consumer failed to join leader")

		snapshot = readFn(t, out2, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 1)

		time.Sleep(25 * time.Second)

		assign = readFn(t, out2, isAssign)
		assert.Len(t, assign.Grants(), 1)

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		// Worker 1 deregisters
		in <- model.NewDeregister()

		revoke := readFn(t, out, isRevoke)
		assert.Len(t, revoke.Grants(), 1)
		assert.Equal(t, revoke.Grants()[0].State(), model.RevokedGrantState)

		change = readFn(t, out, isClusterChange)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)

		in <- model.NewReleased(revoke.Grants()[0])

		// Worker 2 deregisters
		in2 <- model.NewDeregister()

		revoke = readFn(t, out2, isRevoke)
		assert.Len(t, revoke.Grants(), 1)
		assert.Equal(t, revoke.Grants()[0].State(), model.RevokedGrantState)

		change = readFn(t, out2, isClusterChange)
		assert.Len(t, change.Update().Grants(), 1)
		assert.Equal(t, change.Update().Grants()[0].State(), model.RevokedGrantState)

		in2 <- model.NewReleased(revoke.Grants()[0])

		coord.Close()
		assertx.Closed(t, out)
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_NamedKeyDisconnectDropsNamedShardPenalty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		name := model.NamedDomainKey{Name: "test", Key: model.DomainKey{Region: "centralus", Key: model.MustParseKey("b188ea31-f889-4ce5-9fc9-77fda8ab5c83")}}
		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(4)), model.WithDomainRegions("centralus"), model.WithDomainNamedKeys(name))))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())
		c := coord.(*coordinator)

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)
		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join coordinator")
		defer func() {
			coord.Close()
			assertx.Closed(t, out)
		}()

		readFn(t, out, isClusterSnapshot)
		for range 4 {
			assign := readFn(t, out, isAssign)
			require.Len(t, assign.Grants(), 1)
		}

		_, load := c.alloc.Load()
		require.Zero(t, load.Place)

		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil, keyNameOptions(model.DomainKeyName{Domain: domainName.Domain, Name: "test"}))
		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err, "consumer failed to join coordinator")

		readFn(t, out2, isClusterSnapshot)
		_, load = c.alloc.Load()
		require.Equal(t, namedShardsLoad, load.Place, "matching shard should be marked as named")

		close(in2)
		synctest.Wait()
		assertx.Closed(t, out2)

		namedWorker, ok := c.alloc.Worker(w2.ID())
		require.True(t, ok, "detached worker should remain until lease expiry")
		require.Equal(t, "detached", string(namedWorker.State))

		_, load = c.alloc.Load()
		assert.Zero(t, load.Place, "disconnected consumer should stop influencing named-shard placement")
	})
}

func TestCoordinator_AntiAffinityColocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domainA, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(1)), model.WithDomainAntiAffinity(domain2))))
		require.NoError(t, err)
		domainB, err := model.NewDomain(domainName2, model.Global, time.Now(), model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(1)))))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domainA, domainB}, WithFastActivation())
		c := coord.(*coordinator)

		consumer := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(consumer, serviceName, nil, nil)
		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join coordinator")
		defer func() {
			coord.Close()
			assertx.Closed(t, out)
		}()

		readFn(t, out, isClusterSnapshot)
		for range 2 {
			assign := readFn(t, out, isAssign)
			require.Len(t, assign.Grants(), 1)
		}

		assigned := c.alloc.Assigned(consumer.ID()).All()
		require.Len(t, assigned, 2)
		var shardA, shardB model.Shard
		for _, grant := range assigned {
			switch grant.Unit.Domain {
			case domainName:
				shardA = grant.Unit
			case domainName2:
				shardB = grant.Unit
			}
		}
		require.Equal(t, domainName, shardA.Domain)
		require.Equal(t, domainName2, shardB.Domain)
		require.True(t, shardA.IntersectsRange(shardB))

		load, ok := c.alloc.LoadByWorker(consumer.ID())
		require.True(t, ok)
		assert.Equal(t, antiAffinityLoad, load.Colo)
	})
}

func TestCoordinator_RevokeGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {

		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(2)))))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join coordinator")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		time.Sleep(60 * time.Second)

		assign := readFn(t, out, isAssign)
		require.Len(t, assign.Grants(), 1)

		assign2 := readFn(t, out, isAssign)
		require.Len(t, assign2.Grants(), 1)

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		// connect new consumer
		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil)

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter")), in2)
		require.NoError(t, err, "consumer failed to join coordinator")

		snapshot2 := readFn(t, out2, isClusterSnapshot)
		assert.Len(t, snapshot2.Assignments(), 1)

		time.Sleep(40 * time.Second)

		change2 := readFn(t, out, isClusterChange)
		assert.Len(t, change2.Assign().Assignments(), 1)

		change3 := readFn(t, out2, isClusterChange)
		assert.Len(t, change3.Assign().Assignments(), 1)

		consumer1Assignments := slicex.Filter(change.Assign().Assignments(), func(a model.Assignment) bool {
			return a.Consumer().ID() == w.ID()
		})

		var consumer1Grants []model.GrantInfo
		if len(consumer1Assignments) > 0 {
			consumer1Grants = consumer1Assignments[0].Grants()
		}

		toRevoke := assign.Grants()[0]

		req := NewHandleCoordinatorOperationRequest(serviceName, &splitterprivatepb.CoordinatorOperationRequest{
			Req: &splitterprivatepb.CoordinatorOperationRequest_RevokeGrants{
				RevokeGrants: &splitterprivatepb.CoordinatorRevokeGrantsRequest{
					Service: serviceName.ToProto(),
					Grants: []*splitterprivatepb.CoordinatorRevokeGrantsRequest_ConsumerGrants{
						{
							Consumer: string(w.ID()),
							Grants:   []string{string(toRevoke.ID())},
						},
					},
				},
			},
		})

		// Should revoke specific grant id and re-assign it to second consumer
		_, err = coord.Handle(ctx, req)
		require.NoError(t, err)

		revoke := readFn(t, out, isRevoke)
		assert.Len(t, revoke.Grants(), 1)
		revokedID := revoke.Grants()[0].ID()
		found := slices.ContainsFunc(consumer1Grants, func(g model.GrantInfo) bool {
			return g.ID() == revokedID
		})
		assert.True(t, found, "Revoked grant should be one that consumer 1 had")

		assign3 := readFn(t, out2, isAssign)
		assert.Len(t, assign3.Grants(), 1)
		assignedGrant := assign3.Grants()[0]
		shardMatches := slices.ContainsFunc(consumer1Grants, func(g model.GrantInfo) bool {
			return g.Shard().To == assignedGrant.Shard().To &&
				g.Shard().From == assignedGrant.Shard().From
		})
		assert.True(t, shardMatches, "Assigned grant should have same shard boundaries as one that was revoked")

		coord.Close()
		assertx.Closed(t, out)
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_RelinquishGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(2)))))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)

		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err, "consumer failed to join coordinator")

		snapshot := readFn(t, out, isClusterSnapshot)
		assert.Len(t, snapshot.Assignments(), 0)

		assign := readFn(t, out, isAssign)
		require.Len(t, assign.Grants(), 1)

		assign2 := readFn(t, out, isAssign)
		require.Len(t, assign2.Grants(), 1)

		change := readFn(t, out, isClusterChange)
		assert.Len(t, change.Assign().Assignments(), 1)

		msg := model.NewRevoke(assign.Grants()...)
		in <- msg

		revokeMsg := readFn(t, out, isRevoke)
		require.Len(t, revokeMsg.Grants(), 1)
		assert.Equal(t, revokeMsg.Grants()[0].State(), splitterpb.GrantState_REVOKED)

		coord.Close()
		assertx.Closed(t, out)
	})
}

func TestCoordinator_ReleasesBatchBroadcasts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		const shards = 32
		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(shards)))))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint1")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)
		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err)
		for range shards {
			readFn(t, out, isAssign)
		}

		w2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w2, serviceName, nil, nil)
		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err)

		in <- model.NewDeregister()
		revoke := readFn(t, out, isRevoke)
		require.Len(t, revoke.Grants(), shards)

		time.Sleep(time.Second)
		assertx.Drain(out2)

		// A draining consumer releases its grants one message at a time.
		for _, g := range revoke.Grants() {
			in <- model.NewReleased(g)
		}
		time.Sleep(time.Second)

		var promoted, changes int
		for _, msg := range assertx.Drain(out2) {
			if p, ok := isPromote(msg); ok {
				promoted += len(p.Grants())
			}
			if _, ok := isClusterChange(msg); ok {
				changes++
			}
		}
		assert.Equal(t, shards, promoted)
		assert.LessOrEqual(t, changes, 3, "releases are broadcast per cluster tick, not per message")

		coord.Close()
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_CustomShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		initialShards := []model.ShardingPolicyShard{
			model.NewShardingPolicyShard(model.MustParseKey("00000000-0000-0000-0000-000000000000"), model.MustParseKey("80000000-0000-0000-0000-000000000000"), ""),
			model.NewShardingPolicyShard(model.MustParseKey("80000000-0000-0000-0000-000000000000"), model.MustParseKey("ffffffff-ffff-ffff-ffff-ffffffffffff"), ""),
		}

		sp := model.NewShardingPolicy(2, model.WithShardingPolicyShards(initialShards))
		opts := model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(sp), model.WithDomainRegions("centralus")))
		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), opts)

		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		consumer1 := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint1")
		in1 := make(chan model.ConsumerMessage, 1)
		in1 <- newRegister(consumer1, serviceName, nil, nil)

		out1, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in1)
		require.NoError(t, err, "First consumer failed to connect")

		readFn(t, out1, isClusterSnapshot)

		var receivedGrants []model.Grant
		for range 2 {
			assign := readFn(t, out1, isAssign)
			assert.Len(t, assign.Grants(), 1, "Expected a single grant in each assign message")
			receivedGrants = append(receivedGrants, assign.Grants()[0])
		}

		assert.Equal(t, 2, len(receivedGrants), "Should have received 2 shards")

		consumer2 := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(consumer2, serviceName, nil, nil)

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err, "Second consumer failed to connect")

		readFn(t, out2, isClusterSnapshot)

		time.Sleep(40 * time.Second)

		revoke := readFn(t, out1, isRevoke)
		assert.NotNil(t, revoke, "Expected a revoke message")
		assert.Greater(t, len(revoke.Grants()), 0, "Expected at least one grant to be revoked")

		allocate := readFn(t, out2, isAssign)
		assert.NotNil(t, allocate, "Expected an assign message")
		assert.Greater(t, len(allocate.Grants()), 0, "Expected at least one grant to be allocated")

		in1 <- model.NewReleased(revoke.Grants()...)

		promote := readFn(t, out2, isPromote)
		assert.NotNil(t, promote, "Expected a promote message")
		assert.Greater(t, len(promote.Grants()), 0, "Expected at least one grant to be promoted")
		assert.Equal(t, model.ActiveGrantState, promote.Grants()[0].State(), "Expected active state")

		in1 <- model.NewDeregister()
		in2 <- model.NewDeregister()

		coord.Close()
	})
}

func TestCoordinator_RegionSpecificShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		customShards := []model.ShardingPolicyShard{
			model.NewShardingPolicyShard(model.MustParseKey("00000000-0000-0000-0000-000000000000"), model.MustParseKey("10000000-0000-0000-0000-000000000000"), "centralus"),
			model.NewShardingPolicyShard(model.MustParseKey("10000000-0000-0000-0000-000000000000"), model.MustParseKey("20000000-0000-0000-0000-000000000000"), "eastus"),
		}

		sp := model.NewShardingPolicy(2, model.WithShardingPolicyShards(customShards))
		opts := model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(sp), model.WithDomainRegions("centralus", "eastus")))
		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), opts)

		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		expectedRegionResults := map[model.Region][]uuidx.Range{
			"centralus": {
				uuidx.MustNewRange(uuid.MustParse("00000000-0000-0000-0000-000000000000"), uuid.MustParse("10000000-0000-0000-0000-000000000000")),
				uuidx.MustNewRange(uuid.MustParse("10000000-0000-0000-0000-000000000000"), uuid.MustParse("80000000-0000-0000-0000-000000000000")),
				uuidx.MustNewRange(uuid.MustParse("80000000-0000-0000-0000-000000000000"), uuid.MustParse("ffffffff-ffff-ffff-ffff-ffffffffffff")),
			},
			"eastus": {
				uuidx.MustNewRange(uuid.MustParse("00000000-0000-0000-0000-000000000000"), uuid.MustParse("10000000-0000-0000-0000-000000000000")),
				uuidx.MustNewRange(uuid.MustParse("10000000-0000-0000-0000-000000000000"), uuid.MustParse("20000000-0000-0000-0000-000000000000")),
				uuidx.MustNewRange(uuid.MustParse("20000000-0000-0000-0000-000000000000"), uuid.MustParse("80000000-0000-0000-0000-000000000000")),
				uuidx.MustNewRange(uuid.MustParse("80000000-0000-0000-0000-000000000000"), uuid.MustParse("ffffffff-ffff-ffff-ffff-ffffffffffff"))},
		}

		consumer1 := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint1")
		in1 := make(chan model.ConsumerMessage, 1)
		in1 <- newRegister(consumer1, serviceName, nil, nil)

		out1, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in1)
		require.NoError(t, err, "Consumer from centralus failed to connect")

		readFn(t, out1, isClusterSnapshot)

		var allGrants []model.Grant
		for range 7 {
			assign := readFn(t, out1, isAssign)
			allGrants = append(allGrants, assign.Grants()[0])
		}

		consumer2 := model.NewInstance(location.NewInstance(location.New("eastus", "pod1")), "endpoint1")
		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(consumer2, serviceName, nil, nil)

		out2, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("eastus", "splitter1")), in2)
		require.NoError(t, err, "Consumer from eastus failed to connect")

		readFn(t, out2, isClusterSnapshot)

		time.Sleep(70 * time.Second)

		var eastusGrants []model.Grant
		for range 4 {
			assign := readFn(t, out2, isAssign)
			eastusGrants = append(eastusGrants, assign.Grants()[0])
		}

		assert.True(t, matchesRange(allGrants, expectedRegionResults["centralus"], "centralus"), "Expected centralus ranges not found in allGrants")
		assert.True(t, matchesRange(eastusGrants, expectedRegionResults["eastus"], "eastus"), "Expected eastus ranges not found in eastusGrants")

		in1 <- model.NewDeregister()
		in2 <- model.NewDeregister()
		coord.Close()
	})
}

func matchesRange(grants []model.Grant, ranges []uuidx.Range, region string) bool {
	return slices.ContainsFunc(grants, func(grant model.Grant) bool {
		return slices.ContainsFunc(ranges, func(r uuidx.Range) bool {
			return uuidx.Equal(r.From(), uuid.UUID(grant.Shard().From)) &&
				uuidx.Equal(r.To(), uuid.UUID(grant.Shard().To)) &&
				grant.Shard().Region == model.Region(region)
		})
	})
}

func TestObserverConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		coord, _ := setup(ctx, t, []model.Domain{}, WithFastActivation())

		observer := location.NewNamedInstance("observer-1", location.New("us-west-2", "fubar-xyz123"))
		observerInstance := model.NewInstance(observer, "foo")
		in := make(chan core.ObserverClientMessage, 10)
		sid := session.NewID()

		registerMsg := core.NewObserverRegisterMessage(observerInstance, serviceName)
		in <- core.NewObserverRegisterRequest(registerMsg)

		out, err := coord.Observe(ctx, sid, observer, in)
		require.NoError(t, err)
		require.NotNil(t, out)

		snapshot := readFn(t, out, isObserverClusterSnapshot)
		require.NotNil(t, snapshot)

		coord.Close()

		select {
		case <-out:
		case <-time.After(time.Second):
			t.Fatal("Observer channel should be closed")
		}
	})
}

func TestObserverReceivesClusterUpdates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		observer := location.NewInstance(location.New("us-west-2", "fubar-xyz123"))
		observerInstance := model.NewInstance(observer, "foo")
		in := make(chan core.ObserverClientMessage, 10)
		sid := session.NewID()

		registerMsg := core.NewObserverRegisterMessage(observerInstance, serviceName)
		in <- core.NewObserverRegisterRequest(registerMsg)
		out, err := coord.Observe(ctx, sid, observer, in)
		require.NoError(t, err)

		msg := readFn(t, out, isObserverClusterSnapshot)
		require.NotNil(t, msg)

		consumer := location.NewInstance(location.New("us-west-2", "fubar-xyz-123"))
		consumerIn := make(chan model.ConsumerMessage, 10)
		consumerSid := session.NewID()

		consumerInstance := model.NewInstance(consumer, "foo")
		consumerIn <- newRegister(consumerInstance, serviceName, nil, nil)

		_, err = coord.Connect(ctx, consumerSid, consumer, consumerIn)
		require.NoError(t, err)

		time.Sleep(200 * time.Millisecond)

		change := readFn(t, out, isObserverClusterChange)
		require.NotNil(t, change)

		assignments := change.Assign().Assignments()
		require.Len(t, assignments, 1, "should have one assignment for the new consumer")
		require.Equal(t, consumerInstance.ID(), assignments[0].Consumer().ID(), "assignment should be for the consumer we added")

		coord.Close()
	})
}

func TestMultipleObservers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain}, WithFastActivation())

		observers := make([]struct {
			location location.Instance
			instance model.Instance
			in       chan core.ObserverClientMessage
			out      <-chan core.ObserverServerMessage
		}, 3)

		for i := range observers {
			observers[i].location = location.NewInstance(location.New("us-west-2", "fubar-xyz123"))
			observers[i].instance = model.NewInstance(observers[i].location, "foo")
			observers[i].in = make(chan core.ObserverClientMessage, 10)
			sid := session.NewID()

			registerMsg := core.NewObserverRegisterMessage(observers[i].instance, serviceName)
			observers[i].in <- core.NewObserverRegisterRequest(registerMsg)

			out, err := coord.Observe(ctx, sid, observers[i].location, observers[i].in)
			require.NoError(t, err)
			observers[i].out = out

			msg := readFn(t, out, isObserverClusterSnapshot)
			require.NotNil(t, msg)
		}

		consumer := location.NewInstance(location.New("us-west-2", "fubar-xyz-123"))
		consumerIn := make(chan model.ConsumerMessage, 10)
		consumerSid := session.NewID()

		consumerInstance := model.NewInstance(consumer, "foo")
		consumerIn <- newRegister(consumerInstance, serviceName, nil, nil)
		_, err = coord.Connect(ctx, consumerSid, consumer, consumerIn)
		require.NoError(t, err)

		time.Sleep(200 * time.Millisecond)

		for i, obs := range observers {
			change := readFn(t, obs.out, isObserverClusterChange)
			require.NotNil(t, change, "observer %d should receive update", i+1)
			assignments := change.Assign().Assignments()
			require.Equal(t, consumerInstance.ID(), assignments[0].Consumer().ID(), "assignment should be for the consumer we added")
		}

		coord.Close()
	})
}

func TestCoordinator_ConsumerReconnectsWhileSuspended(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(model.NewShardingPolicy(2)),
				model.WithDomainRegions("centralus")),
		))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain})

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint1")
		in1 := make(chan model.ConsumerMessage, 1)
		in1 <- newRegister(w, serviceName, nil, nil)

		sid1 := session.NewID()
		out1, err := coord.Connect(ctx, sid1, location.NewInstance(location.New("centralus", "splitter1")), in1)
		require.NoError(t, err)

		_ = readFn(t, out1, isClusterSnapshot)

		// Advance time but still within suspension period
		time.Sleep(time.Second)

		in2 := make(chan model.ConsumerMessage, 1)
		in2 <- newRegister(w, serviceName, nil, nil) // reconnect the same consumer

		sid2 := session.NewID()
		out2, err := coord.Connect(ctx, sid2, location.NewInstance(location.New("centralus", "splitter1")), in2)
		require.NoError(t, err)

		_ = readFn(t, out2, isClusterSnapshot)

		time.Sleep(7 * time.Second) // still within suspension period
		for _, msg := range assertx.Drain(out2) {
			_, ok := isExtend(msg)
			assert.True(t, ok, "suspended consumer should only receive extend messages")
		}

		time.Sleep(40 * time.Second) // sleep to resume

		assign := readFn(t, out2, isAssign)
		assert.NotEmpty(t, assign.Grants())

		coord.Close()
		assertx.Closed(t, out2)
	})
}

func TestCoordinator_ConsumerSuspendAndResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Regional, time.Now(), model.WithDomainConfig(
			model.NewDomainConfig(
				model.WithDomainShardingPolicy(model.NewShardingPolicy(2)),
				model.WithDomainRegions("centralus")),
		))
		require.NoError(t, err)

		coord, _ := setup(ctx, t, []model.Domain{domain})

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in := make(chan model.ConsumerMessage, 1)
		in <- newRegister(w, serviceName, nil, nil)
		out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
		require.NoError(t, err)

		_ = readFn(t, out, isClusterSnapshot)
		_ = readFn(t, out, isClusterChange)

		req := NewHandleCoordinatorOperationRequest(serviceName, &splitterprivatepb.CoordinatorOperationRequest{
			Req: &splitterprivatepb.CoordinatorOperationRequest_Suspend{
				Suspend: &splitterprivatepb.ConsumerSuspendRequest{
					Service:    serviceName.ToProto(),
					ConsumerId: string(w.ID()),
				},
			},
		})

		resp, err := coord.Handle(ctx, req)
		require.NoError(t, err)
		assert.NotNil(t, resp.GetOperation().GetSuspend())

		time.Sleep(100 * time.Second)

		for _, msg := range assertx.Drain(out) {
			_, ok := isExtend(msg)
			assert.True(t, ok, "suspended consumer should only receive extend messages")
		}

		req = NewHandleCoordinatorOperationRequest(serviceName, &splitterprivatepb.CoordinatorOperationRequest{
			Req: &splitterprivatepb.CoordinatorOperationRequest_Resume{
				Resume: &splitterprivatepb.ConsumerResumeRequest{
					Service:    serviceName.ToProto(),
					ConsumerId: string(w.ID()),
				},
			},
		})

		resp, err = coord.Handle(ctx, req)
		require.NoError(t, err)
		assert.NotNil(t, resp.GetOperation().GetResume())

		time.Sleep(25 * time.Second)

		assign1 := readFn(t, out, isAssign)
		assert.NotEmpty(t, assign1.Grants(), "consumer should receive first grant after resume")

		assign2 := readFn(t, out, isAssign)
		assert.NotEmpty(t, assign2.Grants(), "consumer should receive second grant after resume")

		in <- model.NewDeregister()
		revoke := readFn(t, out, isRevoke)
		in <- model.NewReleased(revoke.Grants()...)

		coord.Close()
		assertx.Closed(t, out)
	})
}

func TestCoordinator_NoGrantsDeregisterRemovedImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		coord, _ := setup(ctx, t, nil, WithFastActivation())

		// Consumer A  will deregister with zero grants.
		a := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint1")
		inA := make(chan model.ConsumerMessage, 1)
		inA <- newRegister(a, serviceName, nil, nil)
		outA, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), inA)
		require.NoError(t, err, "consumer A failed to join")

		// Consumer B observer for cluster broadcasts.
		b := model.NewInstance(location.NewInstance(location.New("centralus", "pod2")), "endpoint2")
		inB := make(chan model.ConsumerMessage, 1)
		inB <- newRegister(b, serviceName, nil, nil)
		outB, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), inB)
		require.NoError(t, err, "consumer B failed to join")

		readFn(t, outB, isClusterSnapshot)

		// A deregisters with no grants.
		inA <- model.NewDeregister()

		change := readFn(t, outB, func(msg model.ConsumerMessage) (model.ClusterChange, bool) {
			c, ok := isClusterChange(msg)
			if !ok {
				return c, false
			}
			return c, slices.Contains(c.Remove().Consumers(), a.ID())
		})
		assert.Contains(t, change.Remove().Consumers(), a.ID(), "A should be listed in Remove")

		assertx.Closed(t, outA)
		coord.Close()
		assertx.Closed(t, outB)
	})
}

func TestCoordinator_ConsumerShardLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		// domain named domainName1 has load tracking enabled.
		sp1 := model.NewShardingPolicy(1)
		opt1 := model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(sp1)))
		domain, err := model.NewDomain(domainName, model.Unit, time.Now(), opt1)
		require.NoError(t, err)

		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, cOut := setupWithServiceConfig(ctx, t, []model.Domain{domain}, cfg, WithFastActivation())
		c := coord.(*coordinator)

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in, out := connectConsumer(ctx, t, coord, w)

		// should assign one shard
		assign := readFn(t, out, isAssign)
		require.Len(t, assign.Grants(), 1)
		shard := assign.Grants()[0].Shard()
		grantId := assign.Grants()[0].ID()

		wg := sync.WaitGroup{}
		wg.Go(func() {
			// out now contains lease extend message, drain and ignore
			chanx.Drain(out)
		})
		defer func() {
			coord.Close()
			assertx.Closed(t, out)
			wg.Wait()
		}()

		size := 300
		p50Load := model.Load(int64(float64(size) * 0.5))
		p75Load := model.Load(int64(float64(size) * 0.75))
		msg := make([]model.ShardLoad, size)
		for i := 1; i <= size; i++ {
			msg[i-1] = model.NewShardLoad(grantId, model.Load(i))
		}
		in <- model.NewShardLoadMessage(msg)
		synctest.Wait()

		require.Contains(t, c.tracker.domains, domainName)
		dl, ok := c.tracker.domains[domainName].domainLoad()
		require.True(t, ok)
		require.Equal(t, p50Load, dl)
		serviceLoad, ok := c.tracker.service.serviceLoad()
		require.True(t, ok)
		require.Equal(t, p75Load, serviceLoad)

		// update createdAt for trackers to simulate time advancing.
		require.NoError(t, c.txn(ctx, func() error {
			updateCreatedAt(c.tracker, time.Now().Add(-(defaultRotationInterval + time.Millisecond)))
			return nil
		}))
		time.Sleep(loadTickerInterval + 10*time.Second)
		synctest.Wait()

		// coordinator should send ServiceStatusMessage to its out chan
		statusMsg := assertx.Element(t, cOut)
		require.Equal(t, c.name.String(), statusMsg.Load().Service().String())

		// tracker should be empty after rotation
		dl, ok = c.tracker.domains[domainName].domainLoad()
		require.False(t, ok, "empty tracker should not have domain load")
		sps := core.NewShard(shard.From, shard.To, shard.Region)
		sl := c.tracker.shardScore(domainName, sps)
		expectedScore := score(100 * (float64(p50Load) / float64(p50Load+p75Load)))
		require.Equal(t, expectedScore, sl)
	})
}

func TestCoordinator_ConsumerShardLoadTracksService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		sp := model.NewShardingPolicy(1)
		opt := model.WithDomainConfig(model.NewDomainConfig(model.WithDomainShardingPolicy(sp)))
		domain, err := model.NewDomain(domainName, model.Global, time.Now(), opt)
		require.NoError(t, err)

		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _ := setupWithServiceConfig(ctx, t, []model.Domain{domain}, cfg, WithFastActivation())
		c := coord.(*coordinator)

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in, out := connectConsumer(ctx, t, coord, w)
		assign := readFn(t, out, isAssign)
		require.Len(t, assign.Grants(), 1)

		wg := sync.WaitGroup{}
		wg.Go(func() {
			chanx.Drain(out)
		})
		defer func() {
			coord.Close()
			assertx.Closed(t, out)
			wg.Wait()
		}()

		in <- model.NewShardLoadMessage([]model.ShardLoad{model.NewShardLoad(assign.Grants()[0].ID(), model.Load(150))})
		synctest.Wait()

		load, ok := c.tracker.service.serviceLoad()
		require.True(t, ok)
		require.Equal(t, model.Load(150), load)
	})
}

func TestCoordinator_RestoresDomainLoadTrackers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		start := testStart()
		shard := newShard(
			domainName,
			model.MustParseKey("00000000-0000-0000-0000-000000000000"),
			model.MustParseKey("80000000-0000-0000-0000-000000000000"),
		)
		expected := newDomainLoadTracker(start, domain1)
		for range 10 {
			expected.add(shard, model.Load(20))
		}
		expected.rotate(start.Add(defaultRotationInterval + time.Second))
		for range 5 {
			expected.add(shard, model.Load(8))
		}
		stale := newDomainLoadTracker(start, domain2)
		for range 10 {
			stale.add(shard, model.Load(20))
		}
		expectedService := newServiceLoadTracker(start, serviceTrackerPercentile)
		for range 10 {
			expectedService.add(model.Load(20))
		}
		expectedService.rotate(start.Add(defaultRotationInterval+time.Second), serviceTrackerPercentile)
		for range 5 {
			expectedService.add(model.Load(8))
		}
		serviceSnapshot, serviceQuantile := expectedService.snapshot()

		status := core.NewServiceStatus(core.NewServiceLoadInfo(serviceName, []core.DomainLoadInfo{
			expected.snapshot(),
			stale.snapshot(),
		}, core.WithServiceTrackerSnapshot(serviceSnapshot), core.WithServiceQuantileInfo(*serviceQuantile)))
		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _ := setupWithServiceConfigAndStatuses(ctx, t, []model.Domain{domain}, cfg, []core.ServiceStatus{status})
		defer coord.Close()

		c := coord.(*coordinator)
		require.NotContains(t, c.tracker.domains, domainName2, "tracker for missing domain should not be restored")
		restored, ok := c.tracker.domains[domainName]
		require.True(t, ok)
		require.Equal(t, expected.domain, restored.domain)
		require.Equal(t, expected.tracker.createdAt, restored.tracker.createdAt)

		load, ok := restored.domainLoad()
		require.True(t, ok)
		require.InDelta(t, 8, float64(load), epsilon)

		require.Equal(t, expected.quantile, restored.quantile)
		require.Equal(t, expectedService.tracker.createdAt, c.tracker.service.tracker.createdAt)
		require.NotNil(t, c.tracker.service.quantile)
		require.InDelta(t, *expectedService.quantile, *c.tracker.service.quantile, epsilon)
		serviceLoad, ok := c.tracker.service.serviceLoad()
		require.True(t, ok)
		require.InDelta(t, 8, float64(serviceLoad), epsilon)
	})
}

func TestCoordinator_RestoresP50ServiceLoadTrackerAndRotatesToP75(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		tracker := newServiceLoadTracker(time.Now(), median)
		const loadRange = 300
		for i := range loadRange {
			tracker.add(model.Load(i + 1))
		}

		snapshot, _ := tracker.snapshot()
		status := core.NewServiceStatus(core.NewServiceLoadInfo(serviceName, nil, core.WithServiceTrackerSnapshot(snapshot)))
		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		// The worker passes the assignment's state, including service status, to the coordinator.
		coord, cOut := setupWithServiceConfigAndStatuses(ctx, t, []model.Domain{domain}, cfg, []core.ServiceStatus{status}, WithFastActivation())
		defer coord.Close()
		c := coord.(*coordinator)
		synctest.Wait()

		require.Equal(t, median, c.tracker.service.tracker.snapshot().Snapshot().Percentile())
		load, ok := c.tracker.service.tracker.quantile.Quantile()
		require.True(t, ok)
		require.InDelta(t, loadRange*median, load, epsilon)

		w := model.NewInstance(location.NewInstance(location.New("centralus", "pod1")), "endpoint")
		in, out := connectConsumer(ctx, t, coord, w)
		assign := readFn(t, out, isAssign)
		require.Len(t, assign.Grants(), 1)
		grantID := assign.Grants()[0].ID()
		var wg sync.WaitGroup
		wg.Go(func() {
			chanx.Drain(out)
		})
		defer func() {
			coord.Close()
			assertx.Closed(t, out)
			wg.Wait()
		}()
		synctest.Wait()

		// trigger serviceLoadTracker to rotate. The new tracker should have percentile equal to serverTrackerPercentile.
		require.NoError(t, c.txn(ctx, func() error {
			updateCreatedAt(c.tracker, time.Now().Add(-(defaultRotationInterval + time.Millisecond)))
			return nil
		}))
		time.Sleep(loadTickerInterval + 10*time.Second)
		synctest.Wait()

		// Rotation publishes the restored p50 and starts an empty p75 tracker.
		rotated := assertx.Element(t, cOut).Load()
		require.True(t, rotated.HasQuantileInfo())
		require.InDelta(t, loadRange*median, rotated.QuantileInfo().Quantile(), epsilon)
		require.Equal(t, serviceTrackerPercentile, rotated.TrackerSnapshot().Snapshot().Percentile())
		_, ok = c.tracker.service.tracker.quantile.Quantile()
		require.False(t, ok)

		loads := make([]model.ShardLoad, 300)

		for i := range loads {
			loads[i] = model.NewShardLoad(grantID, model.Load(i+1))
		}
		in <- model.NewShardLoadMessage(loads)
		synctest.Wait()

		load, ok = c.tracker.service.tracker.quantile.Quantile()
		require.True(t, ok)
		require.InDelta(t, loadRange*serviceTrackerPercentile, load, epsilon)
	})
}

func TestCoordinator_ClearsLoadTrackersWhenTrackingDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domainCfg := model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(1)))
		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(domainCfg))
		require.NoError(t, err)

		shardRange := findShards(domain)[0]
		shard := model.Shard{
			Domain: domainName,
			Type:   model.Global,
			From:   model.Key(shardRange.From()),
			To:     model.Key(shardRange.To()),
		}
		tracker := newDomainLoadTracker(testStart(), domain1)
		tracker.quantile = &domainQuantileInfo{
			domainQuantile: 20,
			shardQuantiles: map[core.Shard]float64{
				core.NewShard(shard.From, shard.To, shard.Region): 60,
			},
		}

		status := core.NewServiceStatus(core.NewServiceLoadInfo(serviceName, []core.DomainLoadInfo{tracker.snapshot()}))
		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _, updates := setupWithServiceConfigAndStatusesAndUpdates(ctx, t, []model.Domain{domain}, cfg, []core.ServiceStatus{status})
		defer coord.Close()

		c := coord.(*coordinator)
		require.Contains(t, c.tracker.domains, domainName)
		work, ok := c.alloc.Unit(shard)
		require.True(t, ok)
		require.Equal(t, allocation.Load(defaultShardScore), work.Load)

		updateTrackLoad := func(enabled bool, version model.Version) {
			serviceCfg := model.NewServiceConfig(model.WithTrackLoad(enabled))
			service, err := model.NewService(serviceName, time.Now(), model.WithServiceConfig(serviceCfg))
			require.NoError(t, err)
			updates <- core.NewServiceUpdate(model.NewServiceInfo(service, version, time.Now()))
			synctest.Wait()
		}

		// disable TrackLoad
		updateTrackLoad(false, 2)
		require.Empty(t, c.tracker.domains)
		_, ok = c.cache.ServiceStatus(serviceName)
		require.False(t, ok)
		work, ok = c.alloc.Unit(shard)
		require.True(t, ok)
		require.Equal(t, defaultShardLoad, work.Load)

		// enable TrackLoad again, allocation should start with default value.
		updateTrackLoad(true, 3)
		require.Empty(t, c.tracker.domains)
		work, ok = c.alloc.Unit(shard)
		require.True(t, ok)
		require.Equal(t, defaultShardLoad, work.Load)
	})
}

func TestCoordinator_DomainChangesPreserveLoadTrackers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		domain, err := model.NewDomain(domainName, model.Unit, time.Now())
		require.NoError(t, err)

		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _, updates := setupWithServiceConfigAndStatusesAndUpdates(ctx, t, []model.Domain{domain}, cfg, nil)
		defer coord.Close()
		c := coord.(*coordinator)

		shard := model.Shard{Domain: domainName, Type: model.Unit}
		for range 10 {
			c.tracker.add(testStart(), shard, model.Load(20))
		}
		serviceTracker := c.tracker.service.tracker
		domainTracker := c.tracker.domains[domainName].tracker

		added, err := model.NewDomain(domainName2, model.Unit, time.Now())
		require.NoError(t, err)
		serviceInfo := model.NewServiceInfo(c.info.Service(), c.info.Info().Version()+1, time.Now())
		updates <- core.NewDomainUpdate(serviceInfo, added)
		synctest.Wait()

		require.Same(t, serviceTracker, c.tracker.service.tracker, "adding a domain must not reset the service tracker")
		require.Same(t, domainTracker, c.tracker.domains[domainName].tracker, "adding a domain must not reset existing domain trackers")
		require.NotContains(t, c.tracker.domains, domainName2, "a new domain tracker must be created lazily from load observations")

		serviceInfo = model.NewServiceInfo(c.info.Service(), c.info.Info().Version()+1, time.Now())
		updates <- core.NewDomainRemoval(serviceInfo, domainName)
		synctest.Wait()

		var hasDomainTracker bool
		require.NoError(t, c.txn(ctx, func() error {
			_, hasDomainTracker = c.tracker.domains[domainName]
			return nil
		}))
		require.True(t, hasDomainTracker, "domain tracker cleanup is deferred to the load ticker")
		time.Sleep(loadTickerInterval + time.Minute)
		synctest.Wait()

		require.NotContains(t, c.tracker.domains, domainName)
		require.Same(t, serviceTracker, c.tracker.service.tracker, "removing a domain must not reset the service tracker")
	})
}

func TestCoordinator_RestoredLegacyLoadUsesDefaultScore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domainCfg := model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(2)))
		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(domainCfg))
		require.NoError(t, err)

		shardRange := findShards(domain)[0]
		shard := model.Shard{
			Domain: domainName,
			Type:   model.Global,
			From:   model.Key(shardRange.From()),
			To:     model.Key(shardRange.To()),
		}
		expected := newDomainLoadTracker(testStart(), domain1)
		for range 5 {
			expected.add(shard, model.Load(20))
		}
		expected.quantile = &domainQuantileInfo{
			domainQuantile: 20,
			shardQuantiles: map[core.Shard]float64{
				core.NewShard(shard.From, shard.To, shard.Region): 60,
			},
		}

		status := core.NewServiceStatus(core.NewServiceLoadInfo(serviceName, []core.DomainLoadInfo{expected.snapshot()}))
		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _ := setupWithServiceConfigAndStatuses(ctx, t, []model.Domain{domain}, cfg, []core.ServiceStatus{status})
		defer coord.Close()

		c := coord.(*coordinator)
		require.Nil(t, c.tracker.service.quantile)
		_, ok := c.tracker.domains[domainName].domainLoad()
		require.False(t, ok, "legacy active domain tracker should restart with the service tracker")
		work, ok := c.alloc.Unit(shard)
		require.True(t, ok)
		require.Equal(t, allocation.Load(defaultShardScore), work.Load)
	})
}

func TestCoordinator_AppliesLoadScoresAfterTrackerRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()

		domainCfg := model.NewDomainConfig(model.WithDomainShardingPolicy(model.NewShardingPolicy(2)))
		domain, err := model.NewDomain(domainName, model.Global, time.Now(), model.WithDomainConfig(domainCfg))
		require.NoError(t, err)

		cfg := model.NewServiceConfig(model.WithTrackLoad(true))
		coord, _ := setupWithServiceConfig(ctx, t, []model.Domain{domain}, cfg)
		defer coord.Close()
		c := coord.(*coordinator)

		require.NoError(t, c.txn(ctx, func() error {
			work := c.alloc.Work()
			require.Len(t, work, 2)
			require.Equal(t, allocation.Load(defaultShardScore), work[0].Load)
			require.Equal(t, allocation.Load(defaultShardScore), work[1].Load)

			now := time.Now()
			tracker := newDomainLoadTracker(now.Add(-defaultRotationInterval-time.Second), domain1)
			c.tracker.service.tracker.createdAt = now.Add(-defaultRotationInterval - time.Second)
			for range 10 {
				tracker.add(work[0].Unit, model.Load(10))
				tracker.add(work[1].Unit, model.Load(30))
				c.tracker.service.add(model.Load(10))
				c.tracker.service.add(model.Load(30))
			}
			c.tracker.domains[domainName] = tracker

			c.rotateTrackerAndRefreshIfNeeded(ctx, now)
			updated := c.alloc.Work()
			require.Len(t, updated, 2)

			loads := []allocation.Load{updated[0].Load, updated[1].Load}
			for _, oldWork := range work {
				score := c.tracker.shardScore(
					oldWork.Unit.Domain,
					core.NewShard(oldWork.Unit.From, oldWork.Unit.To, oldWork.Unit.Region),
				)
				require.Contains(t, loads, allocation.Load(score))
			}
			return nil
		}))
	})
}

// updateCreatedAt updates the createdAt of domainLoadTrackers to simulate time advancing and avoid a long sleep (24 hours).
// With synctest, time.Sleep triggers all tickers to fire within the synctest bubble;
// long sleeps slow the test.
func updateCreatedAt(tracker *loadTracker, createdAt time.Time) {
	tracker.service.tracker.createdAt = createdAt
	for _, domainTracker := range tracker.domains {
		domainTracker.tracker.createdAt = createdAt
	}
}

func connectConsumer(ctx context.Context, t *testing.T, coord Coordinator, w model.Instance) (chan model.ConsumerMessage, <-chan model.ConsumerMessage) {
	t.Helper()

	in := make(chan model.ConsumerMessage, 10)
	in <- newRegister(w, serviceName, nil, nil)

	out, err := coord.Connect(ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
	require.NoError(t, err, "consumer failed to connect")

	readFn(t, out, isClusterSnapshot)
	return in, out
}

func setup(ctx context.Context, t *testing.T, domains []model.Domain, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage) {
	t.Helper()

	return setupWithServiceConfig(ctx, t, domains, model.NewServiceConfig(), opts...)
}

func setupWithServiceConfig(ctx context.Context, t *testing.T, domains []model.Domain, cfg model.ServiceConfig, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage) {
	t.Helper()

	return setupWithServiceConfigAndStatuses(ctx, t, domains, cfg, nil, opts...)
}

func setupWithServiceConfigAndStatuses(ctx context.Context, t *testing.T, domains []model.Domain, cfg model.ServiceConfig, statuses []core.ServiceStatus, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage) {
	t.Helper()

	c, out, _ := setupWithServiceConfigAndStatusesAndUpdates(ctx, t, domains, cfg, statuses, opts...)
	return c, out
}

func setupWithServiceConfigAndStatusesAndUpdates(ctx context.Context, t *testing.T, domains []model.Domain, cfg model.ServiceConfig, statuses []core.ServiceStatus, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage, chan<- core.Update) {
	t.Helper()

	return setupWithService(ctx, t, domains, statuses, []model.ServiceOption{model.WithServiceConfig(cfg)}, opts...)
}

func setupWithServiceOperational(ctx context.Context, t *testing.T, domains []model.Domain, operational model.ServiceOperational, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage) {
	t.Helper()

	c, out, _ := setupWithService(ctx, t, domains, nil, []model.ServiceOption{model.WithServiceOperational(operational)}, opts...)
	return c, out
}

func setupWithService(ctx context.Context, t *testing.T, domains []model.Domain, statuses []core.ServiceStatus, serviceOpts []model.ServiceOption, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage, chan<- core.Update) {
	t.Helper()

	loc := location.New("centralus", "splitter-0")

	tenant, err := model.NewTenant(tenant1, time.Now())
	require.NoError(t, err)

	service, err := model.NewService(serviceName, time.Now(), serviceOpts...)
	require.NoError(t, err)

	state := core.NewState(
		model.NewTenantInfo(tenant, 1, time.Now()),
		[]model.ServiceInfoEx{model.NewServiceInfoEx(model.NewServiceInfo(service, 1, time.Now()), domains)},
		nil, // TODO(jhhurwitz): 12/13/23 Test placements when implemented
		statuses,
	)

	updates := make(chan core.Update)

	c, out := New(ctx, loc, serviceName, state, updates, opts...)
	<-c.Initialized().Closed()

	return c, out, updates
}

func isAssign(msg model.ConsumerMessage) (model.AssignMessage, bool) {
	if msg.IsClientMessage() {
		c, _ := msg.ClientMessage()
		return c.Assign()
	}
	return model.AssignMessage{}, false
}

func isPromote(msg model.ConsumerMessage) (model.PromoteMessage, bool) {
	if msg.IsClientMessage() {
		c, _ := msg.ClientMessage()
		return c.Promote()
	}
	return model.PromoteMessage{}, false
}

func isRevoke(msg model.ConsumerMessage) (model.RevokeMessage, bool) {
	if msg.IsClientMessage() {
		c, _ := msg.ClientMessage()
		return c.Revoke()
	}
	return model.RevokeMessage{}, false
}

func isExtend(msg model.ConsumerMessage) (model.ExtendMessage, bool) {
	if msg.IsClientMessage() {
		c, _ := msg.ClientMessage()
		return c.Extend()
	}
	return model.ExtendMessage{}, false
}

func isClusterSnapshot(msg model.ConsumerMessage) (model.ClusterSnapshot, bool) {
	if msg.IsClusterMessage() {
		c, _ := msg.ClusterMessage()
		return c.Snapshot()
	}
	return model.ClusterSnapshot{}, false
}

func isClusterChange(msg model.ConsumerMessage) (model.ClusterChange, bool) {
	if msg.IsClusterMessage() {
		c, _ := msg.ClusterMessage()
		return c.Change()
	}
	return model.ClusterChange{}, false
}

func isObserverClusterSnapshot(msg core.ObserverServerMessage) (model.ClusterSnapshot, bool) {
	if msg.IsCluster() {
		c, _ := msg.ClusterMessage()
		return c.Snapshot()
	}
	return model.ClusterSnapshot{}, false
}

func isObserverClusterChange(msg core.ObserverServerMessage) (model.ClusterChange, bool) {
	if msg.IsCluster() {
		c, _ := msg.ClusterMessage()
		return c.Change()
	}
	return model.ClusterChange{}, false
}

func readFn[M any, T any](t *testing.T, in <-chan M, fn func(message M) (T, bool)) T {
	t.Helper()
	for {
		select {
		case msg := <-in:
			if transform, ok := fn(msg); ok {
				return transform
			}
			continue
		case <-time.After(1 * time.Second):
			var transform T
			t.Fatal("no message read")
			return transform
		}
	}
}
