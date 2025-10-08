package cluster

import "github.com/dhK98/m_agent_pModel/service/cluster/pb"

/**
채널 관리용 함수 모음
실제 서비스 구현체에서 필요한 채널들을 생성, 데이터 수신의 역할을 수행
*/

// InitChannels - Cluster 초기화 데이터 수신용 채널 관리용 구조체
// MetricChannel - Cluster 메트릭 데이터 수신용 채널 관리용 구조체
type NodeMetricChannel struct {
	MemoryUsage       chan *pb.MemoryUsage
	DiskIO            chan *pb.DiskIO
	NetworkIO         chan *pb.NetworkIO
	RootPathDiskUsage chan *pb.RootPathDiskUsage
}

// NewMetricChannel - Cluster 메트릭 데이터 수신용 채널 생성
func NewMetricChannel() *NodeMetricChannel {
	channels := &NodeMetricChannel{
		MemoryUsage:       make(chan *pb.MemoryUsage, 1),
		DiskIO:            make(chan *pb.DiskIO, 1),
		NetworkIO:         make(chan *pb.NetworkIO, 1),
		RootPathDiskUsage: make(chan *pb.RootPathDiskUsage, 1),
	}
	return channels
}

// ReceiveMetric - Cluster 메트릭 데이터 수신
func ReceiveMetric(mc *NodeMetricChannel) *pb.CollectNodeMetricResponse {
	metricData := &pb.CollectNodeMetricResponse{
		MemoryUsage:       <-mc.MemoryUsage,
		DiskIo:            <-mc.DiskIO,
		NetworkIo:         <-mc.NetworkIO,
		RootPathDiskUsage: <-mc.RootPathDiskUsage,
	}
	close(mc.MemoryUsage)
	close(mc.DiskIO)
	close(mc.NetworkIO)
	close(mc.RootPathDiskUsage)
	return metricData
}
