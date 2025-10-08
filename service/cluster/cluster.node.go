package cluster

import (
	"bytes"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/cluster/pb"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/net"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

/*
*
초기화 데이터 수집 메서드 이름: get + data
메트릭 데이터 수집 메서드 이름: Collect + data
*/

func (cluster *Cluster) getCpuInfo(ch chan *pb.CollectNodeCPUInfoResponse) {
	cpusInfo, err := cpu.Info()
	if err != nil {
		ch <- &pb.CollectNodeCPUInfoResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("[github.com/shirou/gopsutil/v4/cpu]: %s", err.Error()),
		}
		return
	}
	cpuList := make([]*pb.CpuInfo, 0, len(cpusInfo)) // 길이는 0, 용량만 설정
	for _, info := range cpusInfo {
		cpuObj := pb.CpuInfo{
			Valid:        toPtr.Ptr(true),
			Idx:          toPtr.Ptr(info.CPU),
			Model:        info.ModelName,
			Manufacturer: info.VendorID,
			TotalCore:    info.Cores,
		}
		cpuList = append(cpuList, &cpuObj)
	}
	ch <- &pb.CollectNodeCPUInfoResponse{
		Valid:   toPtr.Ptr(true),
		CpuInfo: cpuList,
	}
}

func (cluster *Cluster) getGPUsInfo(ch chan *pb.CollectNodeGPUInfoResponse) {
	switch runtime.GOOS {
	case string(Linux), string(Windows):
		gpuData, err := exec.Command("nvidia-smi", "--query-gpu=pci.bus_id,uuid,name", "--format=csv,noheader").Output()
		if err != nil {
			logger.Log().Error("[getGPUsInfo]: %v", err.Error())
			ch <- &pb.CollectNodeGPUInfoResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[nvidia-smi]: %v", err.Error()),
			}
			return
		}
		lines := strings.Split(strings.TrimSpace(string(gpuData)), "\n")

		gpusInfo := make([]*pb.GpuInfo, 0)

		for idx, line := range lines {
			// 비동기 처리 하고 싶으면 추후 ㄱㄱ
			parts := strings.Split(line, ",")
			if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
				continue
			}
			gpu := pb.GpuInfo{
				Valid:   toPtr.Ptr(true),
				Idx:     toPtr.Ptr(int32(idx)),
				PciAddr: strings.TrimSpace(parts[0]),
				Uuid:    strings.TrimSpace(parts[1]),
				Model:   strings.TrimSpace(parts[2]),
			}
			gpusInfo = append(gpusInfo, &gpu)
		}
		if len(gpusInfo) == 0 {
			logger.Log().Error("[getGPUsInfo]: Not found Valid GPU")
			ch <- &pb.CollectNodeGPUInfoResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[nvidia-smi] Not found Valid GPU"),
			}
			return
		}
		ch <- &pb.CollectNodeGPUInfoResponse{
			Valid:   toPtr.Ptr(true),
			GpuInfo: gpusInfo,
		}
	case string(Darwin):
		logger.Log().Error("[getGPUsInfo]: is not supported OS")
		ch <- &pb.CollectNodeGPUInfoResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("[nvidia-smi]: Darwin is not supported OS"),
		}
	}
}

// collectCPU - CPU 사용률 데이터 수집
func (cluster *Cluster) collectCPU(ch chan *pb.CollectNodeCPUUsageResponse) {
	c, err := cpu.Percent(0, false)
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[collectCPU]: %v", err.Error()))
		// 실패했지만 모니터링 흐름은 유지해야 하므로 기본값 리턴
		ch <- &pb.CollectNodeCPUUsageResponse{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("[github.com/shirou/gopsutil/v4/cpu]: %v", err.Error())}
		return
	}
	ch <- &pb.CollectNodeCPUUsageResponse{Valid: toPtr.Ptr(true), Percent: toPtr.Ptr(c[0])}
}

// collectMem - MEMORY 사용률 데이터 수집
func (cluster *Cluster) collectMem(ch chan *pb.MemoryUsage, wg *sync.WaitGroup) {
	defer wg.Done()
	m, err := mem.VirtualMemory()
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[collectMem]: %v", err.Error()))
		ch <- &pb.MemoryUsage{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("[github.com/shirou/gopsutil/v4/mem]: %v", err.Error())}
		return
	}
	ch <- &pb.MemoryUsage{Valid: toPtr.Ptr(true), Percent: m.UsedPercent}
}

// collectDiskIO - DISK IO 데이터 수집
func (cluster *Cluster) collectDiskIO(ch chan *pb.DiskIO, wg *sync.WaitGroup) {
	defer wg.Done()
	diskIO, err := disk.IOCounters()
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[collectDiskIO]: %v", err.Error()))
		ch <- &pb.DiskIO{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("[github.com/shirou/gopsutil/v4/disk]: %v", err.Error())}
		return
	}

	var total pb.DiskIOInfo

	for _, io := range diskIO {
		total.ReadCount += io.ReadCount
		total.WriteCount += io.WriteCount
		total.ReadBytes += io.ReadBytes
		total.WriteBytes += io.WriteBytes
		total.ReadTime += io.ReadTime
		total.WriteTime += io.WriteTime
		total.IopsInProgress += io.IopsInProgress
		total.WeightedIo += io.WeightedIO
	}

	ch <- &pb.DiskIO{Valid: toPtr.Ptr(true), DiskIoInfo: &total}
}

// collectNetworkIO - NETWORK IO 데이터 수집
func (cluster *Cluster) collectNetworkIO(ch chan *pb.NetworkIO, wg *sync.WaitGroup) {
	defer wg.Done()
	ioCounters, err := net.IOCounters(true)
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[collectNetworkIO]: %v", err.Error()))
		ch <- &pb.NetworkIO{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("[github.com/shirou/gopsutil/v4/net]: %v", err.Error())}
		return
	}
	var networksIO []*pb.NetworkIOInfo
	for _, ioCounter := range ioCounters {
		networksIO = append(networksIO, &pb.NetworkIOInfo{
			Name:        ioCounter.Name,
			BytesSent:   ioCounter.BytesSent,
			BytesRecv:   ioCounter.BytesRecv,
			PacketsSent: ioCounter.PacketsSent,
			PacketsRecv: ioCounter.PacketsRecv,
			Errin:       ioCounter.Errin,
			Errout:      ioCounter.Errout,
			Dropin:      ioCounter.Dropin,
			Dropout:     ioCounter.Dropout,
			Fifoin:      ioCounter.Fifoin,
			Fifoout:     ioCounter.Fifoout,
		})
	}
	ch <- &pb.NetworkIO{Valid: toPtr.Ptr(true), NetworkIoInfo: networksIO}
}

// collectGPU - GPU 사용률 데이터 수집
func (cluster *Cluster) collectGPU(ch chan *pb.CollectNodeGPUUsageResponse) {
	switch runtime.GOOS {
	case string(Linux), string(Windows):
		gpuData, err := exec.Command("nvidia-smi", "--query-gpu=uuid,temperature.gpu,power.draw,utilization.gpu,utilization.memory", "--format=csv,noheader,nounits").Output()
		if err != nil {
			logger.Log().Error(fmt.Sprintf("[collectGPU]: %v", err.Error()))
			ch <- &pb.CollectNodeGPUUsageResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[nvidia-smi]: %v", err.Error()),
			}
			return
		}
		lines := strings.Split(strings.TrimSpace(string(gpuData)), "\n")
		if len(lines) == 0 {
			logger.Log().Error(fmt.Sprintf("[collectGPU]: no GPU data found"))
			ch <- &pb.CollectNodeGPUUsageResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[Not found Valid GPU]"),
			}
			return
		}
		gpuUtilList := make([]*pb.GpuUtil, 0)
		for idx, line := range lines {
			// Check if the line is empty
			fields := strings.Split(strings.TrimSpace(line), ", ")
			if len(fields) != 5 {
				continue
			}

			temp, _ := strconv.Atoi(fields[1])
			usage, _ := strconv.Atoi(fields[3])
			memUsage, _ := strconv.Atoi(fields[4])
			// [0]번은 UUID

			gpuUtilList = append(gpuUtilList, &pb.GpuUtil{
				Index: toPtr.Ptr(int32(idx)),
				Temp:  int64(temp),
				Util:  toPtr.Ptr(int32(usage)),
				Mem:   toPtr.Ptr(int32(memUsage)),
			})

		}
		if len(gpuUtilList) == 0 {
			logger.Log().Error(fmt.Sprintf("[collectGPU]: no GPU data found"))
			ch <- &pb.CollectNodeGPUUsageResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[Not found Valid GPU]"),
			}
			return
		}
		ch <- &pb.CollectNodeGPUUsageResponse{
			Valid: toPtr.Ptr(true),
			List:  gpuUtilList,
		}
	case string(Darwin):
		logger.Log().Errorf("GPU 수집은 macOS에서 지원되지 않습니다")
		ch <- &pb.CollectNodeGPUUsageResponse{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("GPU is not supported on macOS")}
	default:
		logger.Log().Errorf("지원되지 않는 운영체제: %s", runtime.GOOS)
		ch <- &pb.CollectNodeGPUUsageResponse{Valid: toPtr.Ptr(false), Message: fmt.Sprintf("Not supported OS: %s", runtime.GOOS)}
	}
}

// collectStorageUsage - 특정 경로의 스토리지 사용량 조회
func (cluster *Cluster) collectStorageUsage(path string) (int, error) {
	if path == "" {
		return 0, fmt.Errorf("[no path] empty path provided")
	}

	// Windows의 경우 드라이브 경로에 대한 특별한 처리
	if runtime.GOOS == string(Windows) && len(path) == 1 {
		path = path + ":\\"
	}

	usage, err := disk.Usage(path)
	if err != nil {
		return 0, fmt.Errorf("[Agent internal errorType]failed to collect storage usage: %v", err)
	}

	return int(usage.UsedPercent), nil
}

// collectRootPathUsage - 최상위("/") 경로의 스토리지 사용량 조회
func (cluster *Cluster) collectRootPathUsage(ch chan *pb.RootPathDiskUsage, wg *sync.WaitGroup) {
	defer wg.Done()

	rootPath := "/"
	if runtime.GOOS == "windows" {
		rootPath = "C:\\"
	}

	percent, err := cluster.collectStorageUsage(rootPath)
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[collectRootPathUsage]: %v", err.Error()))
		ch <- &pb.RootPathDiskUsage{
			Valid:   toPtr.Ptr(false),
			Message: err.Error(),
		}
		return
	}

	ch <- &pb.RootPathDiskUsage{
		Valid: toPtr.Ptr(true),
		Value: toPtr.Ptr(int32(percent)),
	}
}

func (cluster *Cluster) collectLoginUsers(ch chan *pb.CollectLoginUsersResponse) {
	cmd := exec.Command("who")
	var out bytes.Buffer
	cmd.Stdout = &out

	if err := cmd.Run(); err != nil {
		ch <- &pb.CollectLoginUsersResponse{
			Valid:   toPtr.Ptr(false),
			Message: err.Error(),
		}
	}

	lines := strings.Split(out.String(), "\n")
	userSet := make(map[string]struct{})

	for _, line := range lines {
		if fields := strings.Fields(line); len(fields) > 0 {
			userSet[fields[0]] = struct{}{}
		}
	}

	ch <- &pb.CollectLoginUsersResponse{
		Valid: toPtr.Ptr(true),
		Users: toPtr.Ptr(int64(len(userSet))),
	}
}

func (cluster *Cluster) collectUptime() *pb.CollectUptimeResponse {
	resp := &pb.CollectUptimeResponse{
		Valid: toPtr.Ptr(false), // Initialize Valid as a pointer to false
	}

	cmd := exec.Command("uptime")
	output, err := cmd.Output()
	if err != nil {
		resp.Message = fmt.Sprintf("Failed to execute uptime command: %v", err)
		return resp
	}

	uptimeOutput := strings.TrimSpace(string(output))

	// Regex to capture all parts: current time, uptime duration, users, and load average
	reFullUptime := regexp.MustCompile(
		`(\d{2}:\d{2}:\d{2})\s+up\s+(.*?)(?:,\s*(\d+\s+users?))?,\s*load average:\s*(\d+\.\d+),\s*(\d+\.\d+),\s*(\d+\.\d+)`,
	)
	match := reFullUptime.FindStringSubmatch(uptimeOutput)

	if len(match) < 7 { // Expecting at least 7 groups: full match + 6 captured groups
		resp.Message = fmt.Sprintf("Failed to parse full uptime output. Output: '%s'", uptimeOutput)
		return resp
	}

	// Group 1: Current Time (현재 시스템 시간)
	// 이 값은 resp.Time에 문자열로 저장됩니다.
	resp.Time = match[1]

	// Uptime Duration String (가동 시간)
	uptimeDurationStr := strings.TrimSpace(match[2])
	var totalSeconds int64 = 0

	reDays := regexp.MustCompile(`(\d+)\s+days?`)
	if dayMatch := reDays.FindStringSubmatch(uptimeDurationStr); len(dayMatch) > 1 {
		days, err := strconv.ParseInt(dayMatch[1], 10, 64)
		if err == nil {
			totalSeconds += days * 24 * 60 * 60
		}
	}

	reTime := regexp.MustCompile(`(\d+):(\d+)`)
	if timeMatch := reTime.FindStringSubmatch(uptimeDurationStr); len(timeMatch) > 2 {
		hours, err := strconv.ParseInt(timeMatch[1], 10, 64)
		if err == nil {
			totalSeconds += hours * 60 * 60
		}
		minutes, err := strconv.ParseInt(timeMatch[2], 10, 64)
		if err == nil {
			totalSeconds += minutes * 60
		}
	} else {
		reMinutesOnly := regexp.MustCompile(`(\d+)\s+min(utes?)?`)
		if minMatch := reMinutesOnly.FindStringSubmatch(uptimeDurationStr); len(minMatch) > 1 {
			minutes, err := strconv.ParseInt(minMatch[1], 10, 64)
			if err == nil {
				totalSeconds += minutes * 60
			}
		}
	}

	if totalSeconds == 0 {
		resp.Message = fmt.Sprintf("No recognizable uptime duration found: '%s'", uptimeDurationStr)
		return resp
	}

	// 현재 시간에서 총 가동 시간을 빼서 부팅 시간 계산
	now := time.Now()
	bootTime := now.Add(-time.Second * time.Duration(totalSeconds))

	// resp.Year, resp.Month, resp.Day에는 부팅 날짜 정보 할당
	resp.Year = strconv.Itoa(bootTime.Year())
	resp.Month = fmt.Sprintf("%02d", int(bootTime.Month()))
	resp.Day = fmt.Sprintf("%02d", bootTime.Day())

	// 기존 resp.Hour와 resp.Minute 필드에 부팅 시간의 시(Hour)와 분(Minute) 할당
	resp.Hour = int32(bootTime.Hour())
	resp.Minute = int32(bootTime.Minute())

	// Groups 4, 5, 6: Load Averages
	if l1, err := strconv.ParseFloat(match[4], 32); err == nil {
		resp.LoadAverageMinute1 = float32(l1)
	}
	if l5, err := strconv.ParseFloat(match[5], 32); err == nil {
		resp.LoadAverageMinute5 = float32(l5)
	}
	if l15, err := strconv.ParseFloat(match[6], 32); err == nil {
		resp.LoadAverageMinute15 = float32(l15)
	}

	// If all required parts are parsed, set Valid to true
	// 부팅 시간 정보가 제대로 파싱되었다면 Valid를 true로 설정
	if resp.Time != "" && resp.Year != "" && resp.LoadAverageMinute1 != 0.0 { // 필요한 유효성 검사 조건 추가
		resp.Valid = toPtr.Ptr(true)
		resp.Message = "Uptime data collected successfully."
	} else {
		// 파싱에 실패한 경우
		resp.Message = "Failed to parse all uptime data. Check uptime command output format."
	}

	return resp
}
