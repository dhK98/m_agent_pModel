package main

import (
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/grpc/interceptor"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"google.golang.org/grpc"
	"log"
	"net"
	"strconv"
)

func NewApp() *App {
	return &App{}
}

// Init - 어플리케이션 초기화
func (app *App) Init() {
	// TODO: 지원 OS 확인, 지원되지 않는 OS일 경우 panic
	app.checkOS()
	// TODO: 공통 모듈? 초기화 ex) logger
	app.loadModules()
}

// Run - 어플리케이션 시작
func (app *App) Run() {
	listen, err := net.Listen("tcp", ":"+strconv.Itoa(ConnectionPort))
	if err != nil {
		logger.Log().Error(fmt.Sprintf("Failed to listen on port %d", ConnectionPort))
		logger.Log().Error("[Shutdown] Agent will be shutdown")
		panic(err)
	}

	// TODO: gRPC 서버 등록 및 Interceptor(Header hostname 등록용 interceptor) 등록
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(interceptor.CommonUnaryInterceptor),
		grpc.StreamInterceptor(interceptor.CommonStreamInterceptor),
	)

	// TODO: gRPC 서비스 등록
	app.grpcRegister(grpcServer)

	// TODO: 전역 관리 데이터 초기화 및 등록
	app.settingAppData()

	logger.Log().Info("gRPC server starting on", listen.Addr())

	if err := grpcServer.Serve(listen); err != nil {
		logger.Log().Error(err.Error())
		log.Fatalf("failed to serve: %v", err)
	}
}

// main - GO 프로젝트 시작지점
func main() {
	app := NewApp()
	app.Init()
	app.Run()
}
