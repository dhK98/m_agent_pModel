package cluster

type OsType string

const (
	Windows OsType = "windows"
	Linux   OsType = "linux"
	Darwin  OsType = "darwin"
)

type JsonPartitionsResult struct {
	Partitions []JsonPartition `json:"partitions"`
}

type JsonPartition struct {
	Nodes struct {
		Configured string `json:"configured"`
		Total      int32  `json:"total"`
	} `json:"nodes"`

	Name string `json:"name"`

	Defaults struct {
		Time struct {
			Set      bool  `json:"set"`
			Infinite bool  `json:"infinite"`
			Number   int64 `json:"number"`
		} `json:"time"`
	} `json:"defaults"`
}

type JsonNodesResult struct {
	Nodes []JsonNode `json:"nodes"`
}

type JsonNode struct {
	Address    string   `json:"address"`
	Hostname   string   `json:"hostname"`
	Cpus       int32    `json:"cpus"`
	Gres       string   `json:"gres"`
	State      []string `json:"state"`
	Os         string   `json:"operating_system"`
	RealMemory int64    `json:"real_memory"`
	Sockets    int32    `json:"sockets"`
	Threads    int32    `json:"threads"`
	Version    string   `json:"version"`
}

type JsonAccount struct {
	Description  string `json:"description"`
	Name         string `json:"name"`
	Organization string `json:"organization"`
}

type SearchAccountsResult struct {
	Accounts []JsonAccount `json:"accounts"`
	Errors   []string      `json:"errors"`
}
