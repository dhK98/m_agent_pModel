package accounting

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/accounting/pb"
	"github.com/shirou/gopsutil/v4/process"
	"log"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

var (
	pidRegex     = regexp.MustCompile(`^(\d+)\s+`)
	gpuInfoRegex = regexp.MustCompile(`(?s)GPU ID: (\d+).*?Avg SM Utilization \(%\)\s*\|\s*(\d+).*?Avg Memory Utilization \(%\)\s*\|\s*(\d+)`)
)

func (accounting *Accounting) collectSlurmRunningJobIds() ([]string, error) {
	cmd := exec.Command("squeue", "-h", "-o", "%i", "-t", "R")

	output, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			logger.Log().Errorf("Failed to execute squeue command. Stderr: %s, Error: %v", exitErr.Stderr, err)
		}
		return nil, err
	}

	lines := strings.Split(string(output), "\n")
	jobIDs := make([]string, 0, len(lines))

	for _, line := range lines {
		trimmedLine := strings.TrimSpace(line)
		if trimmedLine != "" {
			jobIDs = append(jobIDs, trimmedLine)
		}
	}

	return jobIDs, nil
}
func (accounting *Accounting) collectSlurmJobSubProcessids(jobId string) ([]int32, error) {
	// Construct the scontrol command
	cmdArgs := []string{"listpids", jobId} // Note: "jobid=" prefix is not needed for this output format
	cmd := exec.Command("scontrol", cmdArgs...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		return nil, fmt.Errorf("failed to run 'scontrol listpids' for job %s: %w, stderr: %s", jobId, err, stderr.String())
	}

	output := stdout.String()
	pids := make([]int32, 0)

	lines := strings.Split(output, "\n")

	for i, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if i == 0 && strings.HasPrefix(line, "PID") {
			continue
		}

		matches := pidRegex.FindStringSubmatch(line)
		if len(matches) > 1 {
			if n, err := strconv.ParseInt(matches[1], 10, 32); err == nil {
				pids = append(pids, int32(n))
			}
		}
	}
	return pids, nil
}

func (accounting *Accounting) collectCpuUsagePerProcess(ch chan float64, wg *sync.WaitGroup, processId int32) {
	defer wg.Done()
	pid, err := process.NewProcess(processId)
	if err != nil {
		logger.Log().Error("process ID search <UNK>")
		ch <- 0.0
		return
	}

	cpuPercent, err := pid.CPUPercent()
	if err != nil {
		ch <- 0.0
		return
	}

	ch <- cpuPercent
}

func (accounting *Accounting) CollectCpuUsageAverageOfProcesses(ch chan *pb.CpuUsage, wg *sync.WaitGroup, processIds []int32) {
	defer wg.Done()
	if len(processIds) == 0 {
		ch <- &pb.CpuUsage{
			Valid:   toPtr.Ptr(true),
			Percent: toPtr.Ptr(0.0),
		}
		return
	}

	cpuChan := make(chan float64, len(processIds))
	var waitGroup sync.WaitGroup

	for _, pid := range processIds {
		waitGroup.Add(1)
		go accounting.collectCpuUsagePerProcess(cpuChan, &waitGroup, pid)
	}

	waitGroup.Wait()
	close(cpuChan)

	totalCpuUsage := 0.0
	var measuredCount int
	for cpuPercent := range cpuChan {
		if cpuPercent > 0.0 {
			totalCpuUsage += cpuPercent
			measuredCount++
		}
	}

	cpuAvg := totalCpuUsage / float64(measuredCount)
	ch <- &pb.CpuUsage{
		Valid:   toPtr.Ptr(true),
		Percent: toPtr.Ptr(cpuAvg),
	}
}

func (accounting *Accounting) collectMemoryUsagePerProcess(ch chan float32, wg *sync.WaitGroup, processId int32) {
	defer wg.Done()
	pid, err := process.NewProcess(processId)
	if err != nil {
		logger.Log().Error("process ID search <UNK>")
		ch <- 0.0
		return
	}
	memoryPercent, err := pid.MemoryPercent()
	if err != nil {
		logger.Log().Error("Failed to get MEM percent", err.Error())
		ch <- 0.0
		return
	}
	ch <- memoryPercent
}

func (accounting *Accounting) CollectMemoryUsageAverageOfProcesses(ch chan *pb.MemoryUsage, wg *sync.WaitGroup, processIds []int32) {
	defer wg.Done()
	if len(processIds) == 0 {
		ch <- &pb.MemoryUsage{
			Valid:   toPtr.Ptr(true),
			Percent: toPtr.Ptr(0.0),
		}
		return
	}

	memChan := make(chan float32, len(processIds))
	var waitGroup sync.WaitGroup

	for _, pid := range processIds {
		waitGroup.Add(1)
		go accounting.collectMemoryUsagePerProcess(memChan, &waitGroup, pid)
	}
	waitGroup.Wait()
	close(memChan)

	var totalMemoryUsage float32
	var measuredCount int
	for memPercent := range memChan {
		if memPercent > 0.0 {
			totalMemoryUsage += memPercent
			measuredCount++
		}
	}

	memAvg := totalMemoryUsage / float32(measuredCount)

	ch <- &pb.MemoryUsage{
		Valid:   toPtr.Ptr(true),
		Percent: toPtr.Ptr(float64(memAvg)),
	}
}

func (accounting *Accounting) collectDiskIOPerProcess(ch chan *process.IOCountersStat, wg *sync.WaitGroup, processId int32) {
	defer wg.Done()
	pid, err := process.NewProcess(processId)
	if err != nil {
		logger.Log().Error("process ID search <UNK>")
		return
	}

	ioCounters, err := pid.IOCounters()
	if err != nil {
		logger.Log().Error("Failed to get IO counters", err.Error())
		return
	}
	ch <- ioCounters

}

func (accounting *Accounting) CollectDIskIOAverageOfProcesses(ch chan *pb.DiskIO, wg *sync.WaitGroup, processIds []int32) {
	defer wg.Done()
	if len(processIds) == 0 {
		ch <- &pb.DiskIO{
			Valid:          toPtr.Ptr(true),
			ReadCount:      0,
			WriteCount:     0,
			ReadBytes:      0,
			WriteBytes:     0,
			DiskReadBytes:  0,
			DiskWriteBytes: 0,
		}
		return
	}

	diskChan := make(chan *process.IOCountersStat, len(processIds))
	var waitGroup sync.WaitGroup

	for _, pid := range processIds {
		waitGroup.Add(1)
		go accounting.collectDiskIOPerProcess(diskChan, &waitGroup, pid)
	}
	waitGroup.Wait()
	close(diskChan)

	var avgReadCount uint64
	var avgWriteCount uint64
	var avgReadBytes uint64
	var avgWriteBytes uint64
	var avgDiskReadBytes uint64
	var avgDiskWriteBytes uint64

	var measuredCount int
	for iostat := range diskChan {
		avgReadCount += iostat.ReadCount
		avgWriteCount += iostat.WriteCount
		avgReadBytes += iostat.ReadBytes
		avgWriteBytes += iostat.WriteBytes
		avgDiskWriteBytes += iostat.DiskWriteBytes
		avgDiskReadBytes += iostat.DiskReadBytes
		measuredCount++
	}

	if avgReadCount != 0 {
		avgReadCount = avgReadCount / uint64(measuredCount)
	}
	if avgWriteCount != 0 {
		avgWriteCount = avgWriteCount / uint64(measuredCount)
	}
	if avgReadBytes != 0 {
		avgReadBytes = avgReadBytes / uint64(measuredCount)
	}
	if avgWriteBytes != 0 {
		avgWriteBytes = avgWriteBytes / uint64(measuredCount)
	}
	if avgDiskReadBytes != 0 {
		avgDiskReadBytes = avgDiskReadBytes / uint64(measuredCount)
	}
	if avgDiskWriteBytes != 0 {
		avgDiskWriteBytes = avgDiskWriteBytes / uint64(measuredCount)
	}

	ch <- &pb.DiskIO{
		Valid:          toPtr.Ptr(true),
		ReadCount:      avgReadCount,
		WriteCount:     avgWriteCount,
		ReadBytes:      avgReadBytes,
		WriteBytes:     avgWriteBytes,
		DiskReadBytes:  avgDiskReadBytes,
		DiskWriteBytes: avgDiskWriteBytes,
	}
}

func (accounting *Accounting) collectGpuUtilPerJobId(ch chan *pb.GpusUtil, wg *sync.WaitGroup, jobId string) {
	defer wg.Done()

	//cmd := exec.Command("bash", "-c", fmt.Sprintf("dcgmi stats -v -j %s", jobId))
	cmd := exec.Command("dcgmi", "stats", "-v", "-j", jobId)

	output, err := cmd.Output()
	if err != nil {
		// 명령 실행 실패 시 에러 로그 상세화
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			log.Printf("ERROR: Failed to execute dcgmi command for job %s. Stderr: %s, Error: %v", jobId, string(exitErr.Stderr), err)
		} else {
			log.Printf("ERROR: Failed to execute dcgmi command for job %s: %v", jobId, err)
		}
		ch <- &pb.GpusUtil{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("GPU command execution errorType: %s", err.Error())}
		return
	}

	outputStr := string(output)

	var gpuList []*pb.GpuUtil

	gpuBlockDelimiter := "\n+------------------------------------------------------------------------------+\n"
	rawBlocks := strings.Split(outputStr, gpuBlockDelimiter)

	processedBlocks := make([]string, 0)
	for i, block := range rawBlocks {
		if i == 0 {
			// 첫 번째 블록이 "Successfully retrieved statistics..."로 시작할 가능성이 높습니다.
			// 실제 GPU ID 섹션이 시작하는 부분부터 잘라냅니다.
			if strings.Contains(block, "| GPU ID:") {
				startIndex := strings.Index(block, "| GPU ID:")
				if startIndex != -1 {
					block = block[startIndex:]
				}
			} else {
				// 첫 블록에 GPU 정보가 아예 없으면 건너뜁니다.
				continue
			}
		}

		trimmedBlock := strings.TrimSpace(block)
		if trimmedBlock != "" {
			processedBlocks = append(processedBlocks, trimmedBlock)
		}
	}

	if len(processedBlocks) == 0 {
		log.Printf("WARNING: No GPU data blocks identified after splitting dcgmi output for job %s.", jobId)
		ch <- &pb.GpusUtil{Valid: toPtr.Ptr(true), Message: "No GPU utilization data found for this job.", List: []*pb.GpuUtil{}}
		return
	}

	//gpuInfoRegex := regexp.MustCompile(`(?s)GPU ID: (\d+).*?Avg SM Utilization \(%\)\s*\|\s*(\d+).*?Avg Memory Utilization \(%\)\s*\|\s*(\d+)`)

	for _, gpuBlockContent := range processedBlocks {
		matches := gpuInfoRegex.FindStringSubmatch(gpuBlockContent)

		if len(matches) < 4 { // 전체 매치(0), GPU ID(1), SM Util(2), Mem Util(3)
			log.Printf("WARNING: Failed to parse detailed GPU info from block for job %s. Block content (partial):\n%s\n", jobId, gpuBlockContent[:min(len(gpuBlockContent), 500)])
			continue
		}

		gpuIDStr := matches[1]
		smUtilStr := matches[2]
		memUtilStr := matches[3]

		gpuIDInt, err := strconv.ParseInt(gpuIDStr, 10, 32)
		if err != nil {
			log.Printf("WARNING: Failed to convert GPU ID '%s' to int for job %s: %v\n", gpuIDStr, jobId, err)
			continue
		}

		smUtil, err := strconv.Atoi(smUtilStr)
		if err != nil {
			log.Printf("WARNING: Failed to convert SM Utilization '%s' to int for job %s, GPU ID %d: %v\n", smUtilStr, jobId, gpuIDInt, err)
			continue
		}
		memUtil, err := strconv.Atoi(memUtilStr)
		if err != nil {
			log.Printf("WARNING: Failed to convert Memory Utilization '%s' to int for job %s, GPU ID %d: %v\n", memUtilStr, jobId, gpuIDInt, err)
			continue
		}

		gpuList = append(gpuList, &pb.GpuUtil{
			Idx:  toPtr.Ptr(int32(gpuIDInt)),
			Util: toPtr.Ptr(int32(smUtil)),
			Mem:  toPtr.Ptr(int32(memUtil)),
		})
	}

	if len(gpuList) == 0 {
		ch <- &pb.GpusUtil{Valid: toPtr.Ptr(true), Message: "not found gpu usage.", List: []*pb.GpuUtil{}}
	} else {
		ch <- &pb.GpusUtil{Valid: toPtr.Ptr(true), List: gpuList}
	}
}

func (accounting *Accounting) collectSlurmJobMetricsPerJobId(ch chan *pb.JobMetrics, wg *sync.WaitGroup, JobId string) {
	defer wg.Done()
	processIds, err := accounting.collectSlurmJobSubProcessids(JobId)
	if err != nil {
		logger.Log().Errorf("Failed to collect Slurm Job Sub Process IDs for job %s: %v", JobId, err)
		return
	}

	if len(processIds) == 0 {
		logger.Log().Infof("No subprocesses found for job %s, sending default metrics.", JobId)
		return
	}

	var waitGroup sync.WaitGroup
	cpuChan := make(chan *pb.CpuUsage, 1)
	memChan := make(chan *pb.MemoryUsage, 1)
	diskChan := make(chan *pb.DiskIO, 1)
	gpuChan := make(chan *pb.GpusUtil, 1)

	waitGroup.Add(4)
	go accounting.CollectCpuUsageAverageOfProcesses(cpuChan, &waitGroup, processIds)
	go accounting.CollectMemoryUsageAverageOfProcesses(memChan, &waitGroup, processIds)
	go accounting.CollectDIskIOAverageOfProcesses(diskChan, &waitGroup, processIds)
	go accounting.collectGpuUtilPerJobId(gpuChan, &waitGroup, JobId)
	waitGroup.Wait()

	close(cpuChan)
	close(memChan)
	close(diskChan)
	close(gpuChan)

	cpuMetrics := <-cpuChan
	memMetrics := <-memChan
	diskMetrics := <-diskChan
	gpuMetrics := <-gpuChan

	if cpuMetrics != nil && memMetrics != nil && diskMetrics != nil && gpuMetrics != nil {
		ch <- &pb.JobMetrics{
			JobId:       toPtr.Ptr(JobId),
			CpuUsage:    cpuMetrics,
			DiskIo:      diskMetrics,
			MemoryUsage: memMetrics,
			GpusUtil:    gpuMetrics,
		}
	}
}
