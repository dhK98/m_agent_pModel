package job

import (
	"context"
	"github.com/dhK98/m_agent_pModel/service/job/pb"
	"io"
)

type Job struct {
	pb.UnimplementedGRPCJobServer
}

func (job *Job) CollectSlurmSacctJob(ctx context.Context, req *pb.CollectSlurmSacctJobRequest) (*pb.CollectSlurmSacctJobResponse, error) {
	return job.collectSlurmSacctJob(req.JobId), nil
}

func (job *Job) CollectSlurmEndJobs(stream pb.GRPCJob_CollectSlurmEndJobsServer) error {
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

		data := job.collectSlurmEndJobs()
		if err := stream.Send(data); err != nil {
			return err
		}
	}
}

func (job *Job) CollectSlurmRunningJobs(stream pb.GRPCJob_CollectSlurmRunningJobsServer) error {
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

		data := job.collectSlurmRunningJobs()
		if err := stream.Send(data); err != nil {
			return err
		}
	}
}

func (job *Job) CollectSlurmPendingJobs(stream pb.GRPCJob_CollectSlurmPendingJobsServer) error {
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

		data := job.collectSlurmPendingJobs()
		if err := stream.Send(data); err != nil {
			return err
		}
	}
}
