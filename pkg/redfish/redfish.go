package redfish

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
)

/**
대략적인 권장 동시 요청 수
2~5개 동시 요청:
대부분의 BMC에서 무난하게 처리 가능한 수준입니다. 특별한 부하 없이 안정적입니다.

5~10개 동시 요청:
좀 더 공격적인 수준. 대부분 BMC가 처리 가능하지만, 응답 지연이나 타임아웃 가능성이 조금씩 올라갑니다. 이때부터 타임아웃과 재시도 로직 필수.

10개 이상:
BMC에 따라 과부하가 걸릴 수 있으며, 요청이 실패하거나 느려질 위험이 커집니다. 특히 저사양 BMC에서는 심각한 병목 발생 가능.

비동기로 한번에 5개 이상들어갈 경우, 로직 변경이 필요해 보임 ㅇㅇ;;
*/

type Redfish struct {
	Username *string
	Password *string
	IP       *string
}
type CheckRedfishValidObject struct {
	Name string `json:"Name"`
}

// ExecuteRedfishtool - redfish 구조체를 사용하여 redfishtool 명령어를 실행
func (r *Redfish) ExecuteRedfishtool(command []string, isPath bool) ([]byte, error) {
	var checkedCommand []string
	if isPath {
		checkedCommand = append([]string{"raw", "GET"}, command...)
	} else {
		checkedCommand = command
	}
	if r.Username == nil || r.Password == nil || r.IP == nil {
		return nil, fmt.Errorf("redfish username, password, or ip is nil")
	}
	args := append([]string{
		"-r", *r.IP,
		"-u", *r.Username,
		"-p", *r.Password,
	}, checkedCommand...)

	cmd := exec.Command("/usr/local/bin/redfishtool", args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		return nil, fmt.Errorf("redfish command failed: %s, %w", stderr.String(), err)
	}
	return stdout.Bytes(), nil
}

// CheckRedfishValidity - /redfish/v1을 요청하여 redfish ip, id, pw 유효성 검증
func (r *Redfish) CheckRedfishValidity() bool {
	checkObject, err := r.ExecuteRedfishtool([]string{"/redfish/v1/Systems"}, true)
	if err != nil {
		return false
	}
	var checkRedfishValidObject CheckRedfishValidObject
	if err := json.Unmarshal(checkObject, &checkRedfishValidObject); err != nil {
		return false
	}
	if checkRedfishValidObject.Name == "" {
		return false
	}
	return true
}

// SearchBMCIP - search bmc ip
func SearchBMCIP() (string, error) {
	// 사용하고 있는 Lan port number 찾기
	for _, channel := range []string{"1", "2", "3"} {
		cmd := exec.Command("ipmitool", "lan", "print", channel)
		out, err := cmd.Output()
		if err != nil {
			continue // 해당 채널에서 오류 → 무시하고 다음 채널 확인
		}

		scanner := bufio.NewScanner(bytes.NewReader(out))
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(strings.TrimSpace(line), "IP Address") && !strings.Contains(line, "Source") {
				parts := strings.Split(line, ":")
				if len(parts) == 2 {
					ip := strings.TrimSpace(parts[1])
					return ip, nil
				}
			}
		}
	}

	return "", fmt.Errorf("no valid IPMI IP address found on channels 1–3")
}
