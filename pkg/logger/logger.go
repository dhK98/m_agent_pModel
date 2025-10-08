package logger

import (
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
	"os"
	"path/filepath"
)

var logger *zap.SugaredLogger

// InitLogger : Logger 레벨, 경로 설정 및 초기화
func InitLogger(level string, logPath string) error {
	if err := os.MkdirAll(logPath, os.ModePerm); err != nil {
		return err
	}

	// TODO: 로그 레벨 설정
	var logLevel zapcore.Level
	switch level {
	case "debug":
		logLevel = zap.DebugLevel
	case "info":
		logLevel = zap.InfoLevel
	case "warn":
		logLevel = zap.WarnLevel
	case "errorType":
		logLevel = zap.ErrorLevel
	default:
		logLevel = zap.InfoLevel
	}

	// TODO: 인코더 설정
	encoderConfig := zap.NewProductionEncoderConfig()
	encoderConfig.TimeKey = "timestamp"
	encoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	encoderConfig.StacktraceKey = "" // 스택트레이스 비활성화
	encoder := zapcore.NewJSONEncoder(encoderConfig)

	// TODO: 일반 로그 writer 설정 (with rotation)
	appLogWriter := zapcore.AddSync(&lumberjack.Logger{
		Filename:   filepath.Join(logPath, "app.log"),
		MaxSize:    100,  // 파일 최대 크기 (MB)
		MaxBackups: 30,   // 보관할 백업 파일 최대 개수
		MaxAge:     90,   // 백업 파일 보관 일수
		Compress:   true, // 백업 파일 압축 여부
	})

	// TODO: 에러 로그 writer 설정 (with rotation)
	errorLogWriter := zapcore.AddSync(&lumberjack.Logger{
		Filename:   filepath.Join(logPath, "errorType.log"),
		MaxSize:    100,
		MaxBackups: 30,
		MaxAge:     90,
		Compress:   true,
	})

	// TODO: 콘솔 출력 설정
	consoleWriter := zapcore.Lock(os.Stdout)

	// TODO: Core 설정
	core := zapcore.NewTee(
		zapcore.NewCore(encoder, zapcore.NewMultiWriteSyncer(appLogWriter, consoleWriter), logLevel),
		zapcore.NewCore(encoder, errorLogWriter, zap.ErrorLevel),
	)

	// TODO: 로거 생성
	logger = zap.New(core).Sugar()
	return nil
}

// Log: 로거 메모리위치를 가져와 참조사용
func Log() *zap.SugaredLogger {
	return logger
}
