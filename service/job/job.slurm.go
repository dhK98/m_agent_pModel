package job

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/job/pb"
	"os/exec"
	"strings"
	"sync"
	"time"
)

func UnixSecondsToLocalISO8601String(unixSeconds uint64) string {
	if unixSeconds == 0 {
		return "" // 또는 적절한 기본값
	}
	t := time.Unix(int64(unixSeconds), 0).Local()
	return t.Format(time.RFC3339Nano)
}

func ExecuteSacctCommand(command []string) (*SacctResponse, error) {
	if len(command) == 0 {
		return nil, fmt.Errorf("empty command")
	}

	cmd := exec.Command("/usr/local/bin/sacct", command...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		return nil, fmt.Errorf("command execution failed: %w, stderr: %s", err, stderr.String())
	}

	var sacctResponse SacctResponse
	if err := json.Unmarshal(stdout.Bytes(), &sacctResponse); err != nil {
		return nil, fmt.Errorf("failed to unmarshal sacct JSON output: %w, output: %s", err, stdout.String())
	}

	if len(sacctResponse.Errors) > 0 {
		return nil, fmt.Errorf("sacct reported internal errors: %s", strings.Join(sacctResponse.Errors, "; "))
	}

	return &sacctResponse, nil
}

func (job *Job) convertJSONSlurmJobToProto(jsonJob JSONSlurmJob) (*pb.SlurmSacctJob, error) {

	var nodes []string
	if jsonJob.Nodes != "" {
		rawNodes := strings.Split(jsonJob.Nodes, ",")
		for _, n := range rawNodes {
			trimmedNode := strings.TrimSpace(n)
			if trimmedNode != "" {
				nodes = append(nodes, trimmedNode)
			}
		}
	}

	protoJob := &pb.SlurmSacctJob{
		Account:         jsonJob.Account,
		AllocationNodes: func() *uint32 { v := jsonJob.AllocationNodes; return &v }(), // optional 필드 처리 예시

		// ExitCode 변환
		DerivedExitCode: &pb.ExitCode{
			Status:     jsonJob.DerivedExitCode.Status,
			ReturnCode: jsonJob.DerivedExitCode.ReturnCode,
		},
		ExitCode: &pb.ExitCode{
			Status:     jsonJob.ExitCode.Status,
			ReturnCode: jsonJob.ExitCode.ReturnCode,
		},

		// Time 변환
		Time: &pb.Time{
			Elapsed:   jsonJob.Time.Elapsed,
			End:       UnixSecondsToLocalISO8601String(jsonJob.Time.End),
			Start:     UnixSecondsToLocalISO8601String(jsonJob.Time.Start),
			Suspended: jsonJob.Time.Suspended,
			System: &pb.SystemUserTotalTime{
				Seconds:      toPtr.Ptr(jsonJob.Time.System.Seconds),
				Microseconds: toPtr.Ptr(jsonJob.Time.System.Microseconds),
			},
			Total: &pb.SystemUserTotalTime{
				Seconds:      toPtr.Ptr(jsonJob.Time.Total.Seconds),
				Microseconds: toPtr.Ptr(jsonJob.Time.Total.Microseconds),
			},
			User: &pb.SystemUserTotalTime{
				Seconds:      toPtr.Ptr(jsonJob.Time.User.Seconds),
				Microseconds: toPtr.Ptr(jsonJob.Time.User.Microseconds),
			},
			Eligible:   UnixSecondsToLocalISO8601String(jsonJob.Time.Eligible),
			Submission: UnixSecondsToLocalISO8601String(jsonJob.Time.Submission),
			Limit: &pb.TimeLimit{
				Set:      toPtr.Ptr(jsonJob.Time.Limit.Set),
				Infinite: toPtr.Ptr(jsonJob.Time.Limit.Infinite),
				Number:   toPtr.Ptr(jsonJob.Time.Limit.Number),
			},
		},

		Group:     jsonJob.Group,
		JobId:     toPtr.Ptr(jsonJob.JobID),
		Name:      jsonJob.Name,
		Nodes:     nodes,
		Partition: jsonJob.Partition,
		Qos:       jsonJob.Qos,

		Required: &pb.Required{
			Cpus:   toPtr.Ptr(jsonJob.Required.CPUs),
			Memory: jsonJob.Required.Memory,
			MemoryPerCpu: &pb.MemoryPerCpu{
				Set:      toPtr.Ptr(jsonJob.Required.MemoryPerCpu.Set),
				Infinite: toPtr.Ptr(jsonJob.Required.MemoryPerCpu.Infinite),
				Number:   toPtr.Ptr(jsonJob.Required.MemoryPerCpu.Number),
			},
			MemoryPerNode: &pb.MemoryPerNode{
				Set:      toPtr.Ptr(jsonJob.Required.MemoryPerNode.Set),
				Infinite: toPtr.Ptr(jsonJob.Required.MemoryPerNode.Infinite),
				Number:   toPtr.Ptr(jsonJob.Required.MemoryPerNode.Number),
			},
		},

		Script: jsonJob.Script,
		State: &pb.State{
			Current: jsonJob.State.Current,
			Reason:  jsonJob.State.Reason,
		},
		SubmitLine: jsonJob.SubmitLine,

		Tres: &pb.Tres{
			Allocated: make([]*pb.TresItem, len(jsonJob.Tres.Allocated)),
			Requested: make([]*pb.TresItem, len(jsonJob.Tres.Requested)),
		},
		User:             jsonJob.User,
		WorkingDirectory: jsonJob.WorkingDirectory,
	}

	for i, item := range jsonJob.Tres.Allocated {
		protoJob.Tres.Allocated[i] = &pb.TresItem{
			Type:  item.Type,
			Name:  item.Name,
			Id:    int32(item.ID),
			Count: item.Count,
		}
	}
	for i, item := range jsonJob.Tres.Requested {
		protoJob.Tres.Requested[i] = &pb.TresItem{
			Type:  item.Type,
			Name:  item.Name,
			Id:    int32(item.ID),
			Count: item.Count,
		}
	}

	return protoJob, nil
}

// conversionGrpcType - SacctResponse 전체를 변환하는 함수
func (job *Job) conversionGrpcType(sacctResp *SacctResponse) ([]*pb.SlurmSacctJob, error) {
	if sacctResp == nil {
		return nil, fmt.Errorf("input SacctResponse is nil")
	}
	if len(sacctResp.Jobs) == 0 {
		return []*pb.SlurmSacctJob{}, nil
	}

	protoJobs := make([]*pb.SlurmSacctJob, len(sacctResp.Jobs))

	var wg sync.WaitGroup
	errChan := make(chan error, len(sacctResp.Jobs))

	for i, jsonJob := range sacctResp.Jobs {
		wg.Add(1)
		go func(idx int, jobToConvert JSONSlurmJob) {
			defer wg.Done()
			protoJob, err := job.convertJSONSlurmJobToProto(jobToConvert) // 개별 변환 함수 호출
			if err != nil {
				errChan <- fmt.Errorf("failed to convert job %d: %w", jobToConvert.JobID, err)
				return
			}
			protoJobs[idx] = protoJob
		}(i, jsonJob)
	}

	wg.Wait()
	close(errChan)

	var allErrors []string
	for err := range errChan {
		allErrors = append(allErrors, err.Error())
	}

	if len(allErrors) > 0 {
		return nil, fmt.Errorf("multiple conversion errors occurred: %s", strings.Join(allErrors, "; "))
	}

	return protoJobs, nil
}

// collectSlurmEndJobs 예시 (비동기 conversionGrpcType 사용)
func (job *Job) collectSlurmEndJobs() *pb.CollectSlurmEndJobsResponse {
	endTime := time.Now()
	startTime := endTime.Add(-10 * time.Minute) // 10분 전

	startStr := startTime.Format("2006-01-02T15:04:05")
	endStr := endTime.Format("2006-01-02T15:04:05")

	commandArgs := []string{
		"--json",
		"--format=JobID,Submit,User,JobName,Partition,State,Start,End,Elapsed,ExitCode,AllocCPUS,CPUTime,ConsumedEnergy,MaxRSS,MaxVMSize,ReqTRES,AllocTRES,Timelimit,ReqCPUS,ReqMem,AllocNodes,ReqNodes,Group,Submit,NodeList,PlannedCPU",
		"--state=COMPLETED,CANCELLED,FAILED,TIMEOUT",
		"--starttime", startStr,
		"--endtime", endStr,
		"-X",
	}

	sacctResp, err := ExecuteSacctCommand(commandArgs)
	if err != nil {
		return &pb.CollectSlurmEndJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to execute sacct command for ended jobs: %w", err),
		}
	}

	// 비동기 변환 시작
	// conversionGrpcType이 []*pb.SlurmSacctJob을 반환하도록 수정되었으므로 반환 타입 변경
	protoJobs, err := job.conversionGrpcType(sacctResp)
	if err != nil {
		return &pb.CollectSlurmEndJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to convert sacct response to protobuf for ended jobs: %w", err),
		}
	}

	if len(protoJobs) == 0 {
		return &pb.CollectSlurmEndJobsResponse{
			Valid:   toPtr.Ptr(true),
			Message: fmt.Sprintf("not found end jobs: %v", sacctResp),
		}
	}

	// Proto 응답 조립
	return &pb.CollectSlurmEndJobsResponse{
		Valid:  toPtr.Ptr(true), // 성공적으로 변환되었으므로 true
		Saccts: protoJobs,
	}
}

// collectSlurmRunningJobs 예시 (비동기 conversionGrpcType 사용)
func (job *Job) collectSlurmRunningJobs() *pb.CollectSlurmRunningJobsResponse {
	commandArgs := []string{
		"--json",
		"--format=JobID,Submit,User,JobName,Partition,State,Start,End,Elapsed,ExitCode,AllocCPUS,CPUTime,ConsumedEnergy,MaxRSS,MaxVMSize,ReqTRES,AllocTRES,Timelimit,ReqCPUS,ReqMem,AllocNodes,ReqNodes,Group,Submit,NodeList,PlannedCPU",
		"--state=RUNNING",
		"-X",
	}

	sacctResp, err := ExecuteSacctCommand(commandArgs)
	if err != nil {
		return &pb.CollectSlurmRunningJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to execute sacct command for running jobs: %w", err),
		}
	}

	// 비동기 변환 시작
	protoJobs, err := job.conversionGrpcType(sacctResp)
	if err != nil {
		return &pb.CollectSlurmRunningJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to convert sacct response to protobuf for running jobs: %w", err),
		}
	}

	if len(protoJobs) == 0 {
		return &pb.CollectSlurmRunningJobsResponse{
			Valid:   toPtr.Ptr(true),
			Message: fmt.Sprintf("not found running jobs: %v", sacctResp),
		}
	}
	// Proto 응답 조립
	return &pb.CollectSlurmRunningJobsResponse{
		Valid:  toPtr.Ptr(true),
		Saccts: protoJobs,
	}
}

func (job *Job) collectSlurmSacctJob(jobId string) *pb.CollectSlurmSacctJobResponse {
	if jobId == "" {
		return &pb.CollectSlurmSacctJobResponse{
			Valid:   toPtr.Ptr(false),
			Message: "jobId cannot be empty",
		}
	}

	commandArgs := []string{
		"--json",
		"--format=JobID,Submit,User,JobName,Partition,State,Start,End,Elapsed,ExitCode,AllocCPUS,CPUTime,ConsumedEnergy,MaxRSS,MaxVMSize,ReqTRES,AllocTRES,Timelimit,ReqCPUS,ReqMem,AllocNodes,ReqNodes,Group,Submit,NodeList,PlannedCPU",
		"--jobs", jobId,
		"-X",
	}

	sacctResp, err := ExecuteSacctCommand(commandArgs)
	if err != nil {
		return &pb.CollectSlurmSacctJobResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to execute sacct command for job %s: %w", jobId, err),
		}
	}

	protoJobs, err := job.conversionGrpcType(sacctResp)
	if err != nil {
		return &pb.CollectSlurmSacctJobResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to convert sacct response to protobuf for job %s: %w", jobId, err),
		}
	}

	if len(protoJobs) == 0 {
		return &pb.CollectSlurmSacctJobResponse{
			Valid:   toPtr.Ptr(true),
			Message: fmt.Sprintf("Job with ID %s not found or no matching data.", jobId),
		}
	}

	singleProtoJob := protoJobs[0]

	return &pb.CollectSlurmSacctJobResponse{
		Valid: toPtr.Ptr(true),
		Sacct: singleProtoJob,
	}
}

func (job *Job) collectSlurmPendingJobs() *pb.CollectSlurmPendingJobsResponse {
	commandArgs := []string{
		"--json",
		"--format=JobID,Submit,User,JobName,Partition,State,Start,End,Elapsed,ExitCode,AllocCPUS,CPUTime,ConsumedEnergy,MaxRSS,MaxVMSize,ReqTRES,AllocTRES,Timelimit,ReqCPUS,ReqMem,AllocNodes,ReqNodes,Group,Submit,NodeList,PlannedCPU",
		"--state=PENDING",
		"-X",
	}

	sacctResp, err := ExecuteSacctCommand(commandArgs)
	if err != nil {
		return &pb.CollectSlurmPendingJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to execute sacct command for running jobs: %w", err),
		}
	}

	// 비동기 변환 시작
	protoJobs, err := job.conversionGrpcType(sacctResp)
	if err != nil {
		return &pb.CollectSlurmPendingJobsResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("failed to convert sacct response to protobuf for running jobs: %w", err),
		}
	}

	if len(protoJobs) == 0 {
		return &pb.CollectSlurmPendingJobsResponse{
			Valid:   toPtr.Ptr(true),
			Message: fmt.Sprintf("not found running jobs: %v", sacctResp),
		}
	}
	// Proto 응답 조립
	return &pb.CollectSlurmPendingJobsResponse{
		Valid:  toPtr.Ptr(true),
		Saccts: protoJobs,
	}
}
