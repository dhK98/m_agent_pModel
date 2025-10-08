package cluster

import (
	"context"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/cluster/pb"
	"io"
	"sync"
)

/**
[Cluster 데이터 수집을 위한 실제 서비스 구현체 작성]
- cluster.node.go - 실제 데이터 수집 하위 메서드
- cluster.main.go - 구현체 데이터 수집 및 통신 메인 로직
- cluster.channel.go - 비동기 데이터 수신을 위한 채널 관리 로직
- cluster.type.go - 데이터 관리를 위한 타입, 파싱을 위한 타입
*/

/**
proto build file
- cluster.pb.go
- cluster_grpc.pb.go
*/

// TODO: 실제 서비스 구조체 작성
type Cluster struct {
	pb.UnimplementedGRPCClusterServer
}

func (cluster *Cluster) CollectNodeCPUInfo(ctx context.Context, req *pb.Request) (*pb.CollectNodeCPUInfoResponse, error) {
	ch := make(chan *pb.CollectNodeCPUInfoResponse, 1)
	go cluster.getCpuInfo(ch)
	return <-ch, nil
}

func (cluster *Cluster) CollectNodeGPUInfo(ctx context.Context, req *pb.Request) (*pb.CollectNodeGPUInfoResponse, error) {
	ch := make(chan *pb.CollectNodeGPUInfoResponse, 1)
	go cluster.getGPUsInfo(ch)
	return <-ch, nil
}

func (cluster *Cluster) CollectSlurmClusterInfo(ctx context.Context, req *pb.Request) (*pb.CollectSlurmClusterInfoResponse, error) {
	return cluster.collectSlurmClusterInfo(), nil
}

func (cluster *Cluster) CollectNodeMetric(stream pb.GRPCCluster_CollectNodeMetricServer) error {
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			//fmt.Println("EOF")
			return nil
		}
		if err != nil {
			//fmt.Printf("Error receiving request: %v\n", err)
			return err
		}
		var waitGroup sync.WaitGroup
		// TODO: 채널 생성
		metricDataChannels := NewMetricChannel()
		// TODO: 하위 8개 메서드 요청(동적 조절 필요X)
		waitGroup.Add(4)

		go cluster.collectMem(metricDataChannels.MemoryUsage, &waitGroup)
		go cluster.collectDiskIO(metricDataChannels.DiskIO, &waitGroup)
		go cluster.collectNetworkIO(metricDataChannels.NetworkIO, &waitGroup)
		go cluster.collectRootPathUsage(metricDataChannels.RootPathDiskUsage, &waitGroup)

		waitGroup.Wait()
		data := ReceiveMetric(metricDataChannels)
		if err := stream.Send(data); err != nil {
			return err
		}
	}
}

func (cluster *Cluster) CollectNodeCPUUsage(stream pb.GRPCCluster_CollectNodeCPUUsageServer) error {
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		ch := make(chan *pb.CollectNodeCPUUsageResponse, 1)
		go cluster.collectCPU(ch)

		if err := stream.Send(<-ch); err != nil {
			return err
		} else {
			close(ch)
		}
	}
}

func (cluster *Cluster) CollectNodeGPUUsage(stream pb.GRPCCluster_CollectNodeGPUUsageServer) error {
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		ch := make(chan *pb.CollectNodeGPUUsageResponse, 1)
		go cluster.collectGPU(ch)

		if err := stream.Send(<-ch); err != nil {
			return err
		} else {
			close(ch)
		}
	}
}

func (cluster *Cluster) CollectLoginUsers(stream pb.GRPCCluster_CollectLoginUsersServer) error {
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		ch := make(chan *pb.CollectLoginUsersResponse, 1)
		go cluster.collectLoginUsers(ch)

		if err := stream.Send(<-ch); err != nil {
			return err
		} else {
			close(ch)
		}
	}
}

func (cluster *Cluster) CreateSlurmAccount(ctx context.Context, req *pb.CreateSlurmAccountRequest) (*pb.CreateSlurmAccountResponse, error) {
	return cluster.createSlurmAccount(req.AccountName, req.Description, req.Organization), nil
}

func (cluster *Cluster) DeleteSlurmAccount(ctx context.Context, req *pb.DeleteSlurmAccountRequest) (*pb.DeleteSlurmAccountResponse, error) {
	return cluster.deleteSlurmAccount(req.AccountName), nil
}

func (cluster *Cluster) SearchSlurmAccount(ctx context.Context, req *pb.Request) (*pb.SearchSlurmAccountResponse, error) {
	return cluster.searchSlurmAccount(), nil
}

func (cluster *Cluster) CollectUptime(ctx context.Context, req *pb.Request) (*pb.CollectUptimeResponse, error) {
	return cluster.collectUptime(), nil
}

func (cluster *Cluster) CollectStorageUsage(ctx context.Context, req *pb.CollectStorageUsageRequest) (*pb.CollectStorageUsageResponse, error) {
	storageUsage, err := cluster.collectStorageUsage(req.Path)
	if err != nil {
		return &pb.CollectStorageUsageResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("[Agent Internal Error]: %s", err),
		}, nil
	}
	return &pb.CollectStorageUsageResponse{
		Valid: toPtr.Ptr(true),
		Usage: int32(storageUsage),
	}, nil
}
