package accounting

import (
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/accounting/pb"
	"io"
	"sync"
)

type Accounting struct {
	pb.UnimplementedGRPCAccountingServer
}

func (accounting *Accounting) CollectSlurmJobMetrics(stream pb.GRPCAccounting_CollectSlurmJobMetricsServer) error {
	for {
		_, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		runningJobIds, err := accounting.collectSlurmRunningJobIds()
		if err != nil {
			if err := stream.Send(&pb.CollectSlurmJobMetricsResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[slurm] not supported software: %v", err),
			}); err != nil {
				return err
			}
			return nil
		}

		sendData := &pb.CollectSlurmJobMetricsResponse{Valid: toPtr.Ptr(true)}

		if len(runningJobIds) > 0 {
			var wg sync.WaitGroup
			ch := make(chan *pb.JobMetrics, len(runningJobIds))
			wg.Add(len(runningJobIds))
			for _, jobId := range runningJobIds {
				go accounting.collectSlurmJobMetricsPerJobId(ch, &wg, jobId)
			}

			wg.Wait()

			close(ch)

			jobs := make([]*pb.JobMetrics, 0)
			for jobMetrics := range ch {
				if jobMetrics == nil && jobMetrics.JobId == nil {
					continue
				}
				jobs = append(jobs, jobMetrics)
			}

			if len(jobs) != len(runningJobIds) {
				logger.Log().Debug("Loss Data Occurrence: Slurm JOB")
			}

			if len(jobs) > 0 {
				sendData.JobMetrics = jobs
			}
		}
		if sendData.JobMetrics == nil || len(sendData.JobMetrics) == 0 {
			sendData.Message = "There are currently no running job"
			sendData.JobMetrics = []*pb.JobMetrics{}
		}
		if err := stream.Send(sendData); err != nil {
			return err
		}

	}
}
