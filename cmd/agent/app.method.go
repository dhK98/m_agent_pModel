package main

import (
	"errors"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/appData"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"github.com/dhK98/m_agent_pModel/service/accounting"
	apb "github.com/dhK98/m_agent_pModel/service/accounting/pb"
	"github.com/dhK98/m_agent_pModel/service/cluster"
	cpb "github.com/dhK98/m_agent_pModel/service/cluster/pb"
	"github.com/dhK98/m_agent_pModel/service/job"
	jpb "github.com/dhK98/m_agent_pModel/service/job/pb"
	"google.golang.org/grpc"
	"net"
	"os"
	"os/exec"
	"runtime"
)

// checkOS - OS 체크 ::지원 OS = Linux, Windows, Darwin
func (app *App) checkOS() {
	// 가장 먼저 실행되므로 로거는 못찍음: 아직 로깅서비스가 초기화되지 않은 상태
	osData := runtime.GOOS
	supportedOS := []string{string(cluster.Linux), string(cluster.Windows), string(cluster.Darwin)}
	for _, osElement := range supportedOS {
		if osData == osElement {
			return // 지원되는 OS가 있으면 그냥 반환
		}
	}
	panic("OS not supported")
}

// loadModules - 로깅 서비스 초기화
func (app *App) loadModules() {
	// TODO: 로깅 서비스 하드코딩으로 로그레벨, 경로 지정 후 초기화
	err := logger.InitLogger(LogLevel, LogPath)
	if err != nil {
		panic("errorType in logger init")
	}
}

// settingAppData - 전역 데이터 초기화 및 데이터 저장
func (app *App) settingAppData() {
	logger.Log().Info("Starting Setting")
	// TODO: appData 전역 변수 등록
	appData.Init()
	// TODO appData hostname 등록
	hostname, err := os.Hostname()
	if err != nil {
		logger.Log().Error("Error getting hostname: ", err)
		appData.SetHostname("N/A")
	}
	ip, err := getPrimaryIPv4()
	if err != nil {
		logger.Log().Error("Error getting primary IPv4: ", err)
		appData.SetHostname("N/A")
	}
	appData.SetHostname(hostname)
	appData.SetIP(ip)
	logger.Log().Info(fmt.Sprintf("[settingAppData] Hostname is: %v", hostname))
}

// grpcRegister - grpc 서비스 등록
func (app *App) grpcRegister(s grpc.ServiceRegistrar) {
	logger.Log().Info("Starting GRPC Register")
	// TODO: gRPC Cluster 서비스 구현체 등록
	//app.cluster = &cluster.Cluster{}
	cpb.RegisterGRPCClusterServer(s, &cluster.Cluster{})
	jpb.RegisterGRPCJobServer(s, &job.Job{})
	apb.RegisterGRPCAccountingServer(s, &accounting.Accounting{})

	logger.Log().Info(fmt.Sprintf("[grpcRegister] grpc service is registered"))
}

// restartApp - 재시작
// 서비스 등록시, 재시작코드를 실행하면 오히려 꼬일수도 있음, 그냥 exit를 사용하는게 좋다라고함
func (app *App) restartApp() error {
	logger.Log().Info("Restarting App")

	// TODO: 실행 파일 절대 경로 반환
	exe, err := os.Executable()
	if err != nil {
		logger.Log().Errorf("Failed to get executable path: %v", err)
		return err
	}
	// TODO: 새로운 프로세스를 실행하기 위한 커맨드를 준비함. 인자 그대로
	cmd := exec.Command(exe, os.Args[1:]...)

	// TODO: 새 프로세스의 표준 출력과 표준 에러 출력을 현재 프로세스의 표준 출력/에러에 연결
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Stdin = os.Stdin

	// TODO: 새 프로세스 실행

	if err := cmd.Start(); err != nil {
		logger.Log().Errorf("Failed to start new process: %v", err)
		return err
	}

	// TODO: 현재 프로세스 종료
	logger.Log().Infof("Started new process with PID %d, exiting current process", cmd.Process.Pid)
	app.exit()
	return nil
}

func getPrimaryIPv4() (string, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return "", err
	}
	if len(interfaces) == 0 {
		return "", errors.New("no network interfaces found")
	}

	for _, iface := range interfaces {
		// 인터페이스가 up 상태이고, 루프백이 아닌 경우만 사용
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}

		addrs, err := iface.Addrs()
		if err != nil {
			continue // 오류가 있는 인터페이스는 건너뜀
		}

		for _, addr := range addrs {
			ip := extractIPv4(addr)
			if ip != "" {
				return ip, nil
			}
		}
	}

	return "", errors.New("no valid IPv4 address found")
}

// extractIPv4 - 주소에서 IPv4만 추출 (127.0.0.1 제외)
func extractIPv4(addr net.Addr) string {
	var ip net.IP
	switch v := addr.(type) {
	case *net.IPNet:
		ip = v.IP
	case *net.IPAddr:
		ip = v.IP
	}
	if ip == nil || ip.IsLoopback() {
		return ""
	}
	ip = ip.To4()
	if ip == nil {
		return ""
	}
	return ip.String()
}

func (app *App) exit() {
	os.Exit(0)
}
