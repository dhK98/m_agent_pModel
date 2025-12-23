# Agent

## 개요
- 서버 데이터 수집용 Agent (gRPC 통신)

## 주요 수집 데이터
### 초기화 데이터(proto 파일)
```protobuf
message protobuf {
  OS os = 1;
  Hostname hostname = 2;
  IP ip = 3;
  BIOSVersion bios_version = 4;
  SerialNumber serial_number = 5;
  CPUs cpus = 6;
  Memory memory = 7;
  Platform platform = 8;
  OSKernelVersion os_kernel_version = 9;
  Manufacturer manufacturer = 10;
  Model model = 11;
  CpusInfo cpus_info = 12;
  GpusInfo gpus_info = 13;
}
```

### 메트릭 데이터(proto 파일)
```protobuf
message CollectNMetricResponse {
  CpuUsage cpu_usage = 1;
  MemoryUsage memory_usage = 2;
  GpusUtil gpus_util = 3;
  PowerConsumedWatts power_consumed_watts = 4;
  DiskIO disk_io = 5;
  NetworkIO network_io = 6;
  CpusTemp cpus_temp = 7;
  FanRPM fan_rpm =  9;
  RootPathDiskUsage root_path_disk_usage = 10;
}

```

## 환경
- GO 버전: `1.24`
- 실행가능한 OS: `Linux`, `Windows`
- 호환 GPU: `nvidia GPU`
- OS 종속 패키지: `nvidia-smi`, `redfishtool`, `ipmitool`

## 실행 방법
1. 종속 패키지 설치(Go 모듈): `go mod tidy`
2. 빌드(Build): `go build -o agent`
3. 실행(Run): `./agent`

## proto 파일 build 방법
- `protoc --go_out=. --go-grpc_out=. ./protos/cluster/cluster.proto`

## Agent 주요 정책
- 모든 데이터는 호출될 수 있으나, gRPC proto 하위 필드 Valid로 유효성 구분
- Agenet에서 redfish 데이터 수신시, 유효성 검사 진행 후 status Code로 응답, 요청자가 응답을 받은 경우 statusCode로 응답값 확인 필요
- 초기화 데이터는 Unary, 메트릭 데이터는 Stream을 통해 Backend와 통신

