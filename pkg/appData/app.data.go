package appData

import "sync"

/**
전역 데이터 관리가 필요한 데이터는
AppData 필드로 추가 후 Setter, Getter로 데이터 추가 및 삭제
*/

type AppData struct {
	hostname string
	ip       string
}

var (
	global *AppData
	once   sync.Once
	mutex  sync.RWMutex
)

func Init() {
	once.Do(func() {
		global = &AppData{}
	})
}

// GetHostname hostname getter
func GetHostname() string {
	mutex.RLock()
	defer mutex.RUnlock()
	if global == nil {
		return ""
	}
	return global.hostname
}

func GetIP() string {
	mutex.RLock()
	defer mutex.RUnlock()
	if global == nil {
		return ""
	}
	return global.ip
}

// SetHostname hostname setter
func SetHostname(h string) {
	mutex.Lock()
	defer mutex.Unlock()
	if global != nil {
		global.hostname = h
	}
}

func SetIP(i string) {
	mutex.Lock()
	defer mutex.Unlock()
	if global != nil {
		global.ip = i
	}
}
