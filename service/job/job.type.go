package job

// SacctResponse serves as the root for the JSON array of jobs.
type SacctResponse struct {
	Errors []string       `json:"errors"` // Sometimes errors can be present
	Jobs   []JSONSlurmJob `json:"jobs"`   // Array of job data
}

// JSONSlurmJob represents a single job entry from sacct --json output.
type JSONSlurmJob struct {
	Account         string `json:"account"`
	AllocationNodes uint32 `json:"allocation_nodes"`

	//Comment struct {
	//	Administrator string `json:"administrator"`
	//	Job           string `json:"job"`
	//	System        string `json:"system"`
	//} `json:"comment"`

	//Array struct {
	//	JobID  uint64 `json:"job_id"`
	//	Limits struct {
	//		Max struct {
	//			Running struct {
	//				Tasks uint32 `json:"tasks"`
	//			} `json:"running"`
	//		} `json:"max"`
	//	} `json:"limits"`
	//	TaskID struct {
	//		Set      bool   `json:"set"`
	//		Infinite bool   `json:"infinite"`
	//		Number   uint64 `json:"number"`
	//	} `json:"task_id"`
	//	Task string `json:"task"` // This might be an int or string depending on context
	//} `json:"array"`

	//Association struct {
	//	Account   string `json:"account"`
	//	Cluster   string `json:"cluster"`
	//	Partition string `json:"partition"`
	//	User      string `json:"user"`
	//} `json:"association"`

	//Block       string `json:"block"`
	//Cluster     string `json:"cluster"`
	//Constraints string `json:"constraints"`
	//Container   string `json:"container"`

	// DerivedExitCode: same structure as ExitCode
	DerivedExitCode ExitCode `json:"derived_exit_code"`

	// Time related fields
	Time struct {
		Elapsed    uint64 `json:"elapsed"`
		Eligible   uint64 `json:"eligible"`
		End        uint64 `json:"end"`
		Start      uint64 `json:"start"`
		Submission uint64 `json:"submission"`
		Suspended  uint64 `json:"suspended"`
		System     struct {
			Seconds      uint64 `json:"seconds"`
			Microseconds uint64 `json:"microseconds"`
		} `json:"system"`
		Limit struct {
			Set      bool  `json:"set"`
			Infinite bool  `json:"infinite"`
			Number   int32 `json:"number"` // Minutes
		} `json:"limit"`
		Total struct {
			Seconds      uint64 `json:"seconds"`
			Microseconds uint64 `json:"microseconds"`
		} `json:"total"`
		User struct {
			Seconds      uint64 `json:"seconds"`
			Microseconds uint64 `json:"microseconds"`
		} `json:"user"`
	} `json:"time"`

	ExitCode ExitCode `json:"exit_code"` // ExitCode

	//Extra     string   `json:"extra"`
	Group string `json:"group"`
	//Het       Het      `json:"het"` // Het field details
	JobID uint64 `json:"job_id"`
	Name  string `json:"name"`
	//Licenses  string   `json:"licenses"`
	//Mcs       Mcs      `json:"mcs"`
	Nodes     string `json:"nodes"`
	Partition string `json:"partition"`
	//Hold      bool     `json:"hold"`
	//Priority  Priority `json:"priority"`
	Qos string `json:"qos"`

	// Required resources, based on the latest JSON structure
	Required Required `json:"required"`

	//KillRequestUser string      `json:"kill_request_user"`
	//Reservation     Reservation `json:"reservation"`
	Script string `json:"script"`

	State State `json:"state"` // Job State

	//Steps []Step `json:"steps"` // Array of job steps

	SubmitLine string `json:"submit_line"`

	// Tres (Job-level) - Note: This 'tres' is *different* from step-level 'tres'
	Tres Tres `json:"tres"`

	User             string `json:"user"`
	WorkingDirectory string `json:"working_directory"`
}

// ExitCode struct for both exit_code and derived_exit_code
type ExitCode struct {
	Status     string `json:"status"`
	ReturnCode int32  `json:"return_code"`
}

// Het struct
type Het struct {
	JobID     uint64 `json:"job_id"`
	JobOffset struct {
		Set      bool   `json:"set"`
		Infinite bool   `json:"infinite"`
		Number   uint64 `json:"number"`
	} `json:"job_offset"`
}

// Mcs struct
type Mcs struct {
	Label string `json:"label"`
}

// Priority struct
type Priority struct {
	Set      bool   `json:"set"`
	Infinite bool   `json:"infinite"`
	Number   uint64 `json:"number"` // Use uint64 as it can be a large positive number
}

// Required struct based on the new JSON structure
type Required struct {
	CPUs         uint32 `json:"CPUs"`   // Corrected to "CPUs" for field name
	Memory       uint64 `json:"memory"` // Direct number
	MemoryPerCpu struct {
		Set      bool   `json:"set"`
		Infinite bool   `json:"infinite"`
		Number   uint64 `json:"number"`
	} `json:"memory_per_cpu"`
	MemoryPerNode struct {
		Set      bool   `json:"set"`
		Infinite bool   `json:"infinite"`
		Number   uint64 `json:"number"`
	} `json:"memory_per_node"`
}

// Reservation struct
type Reservation struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
}

// State struct
type State struct {
	Current string `json:"current"`
	Reason  string `json:"reason"`
}

// Wckey struct
type Wckey struct {
	Wckey string   `json:"wckey"`
	Flags []string `json:"flags"`
}

// Tres (Job-level) - Simplified, as `consumed_energy` and `usage` are not directly here in this JSON
type Tres struct {
	Allocated []TresItem `json:"allocated"`
	Requested []TresItem `json:"requested"`
	// Note: consumed_energy and usage are found within step.tres.
	// If you expect them at job level for some jobs, you might need to make them
	// optional fields (`*uint64` for pointer or `omitempty` tag).
	// Based on the provided JSON, they are NOT direct children of the top-level `tres`.
}

// TresItem represents a single TRES entry (CPU, Memory, GRES etc.)
type TresItem struct {
	Type  string `json:"type"`
	Name  string `json:"name"`
	ID    int    `json:"id"`
	Count int32  `json:"count"` // Count can be negative for 'energy' or 'billing'
}

// --- Step-level Structs ---

// Step represents a single step within a job.
type Step struct {
	Time     TimeMetrics `json:"time"` // Reusing TimeMetrics for consistency, adjust if needed
	ExitCode ExitCode    `json:"exit_code"`
	Nodes    struct {
		Count uint32   `json:"count"`
		Range string   `json:"range"`
		List  []string `json:"list"`
	} `json:"nodes"`
	Tasks struct {
		Count uint32 `json:"count"`
	} `json:"tasks"`
	PID string `json:"pid"` // Process ID for the step
	CPU struct {
		RequestedFrequency struct {
			Min struct {
				Set      bool  `json:"set"`
				Infinite bool  `json:"infinite"`
				Number   int32 `json:"number"`
			} `json:"min"`
			Max struct {
				Set      bool  `json:"set"`
				Infinite bool  `json:"infinite"`
				Number   int32 `json:"number"`
			} `json:"max"`
		} `json:"requested_frequency"`
		Governor string `json:"governor"`
	} `json:"CPU"`
	KillRequestUser string `json:"kill_request_user"`
	State           string `json:"state"`
	Statistics      struct {
		CPU struct {
			ActualFrequency uint64 `json:"actual_frequency"` // Large number, use uint64
		} `json:"CPU"`
		Energy struct {
			Consumed struct {
				Set      bool   `json:"set"`
				Infinite bool   `json:"infinite"`
				Number   uint64 `json:"number"`
			} `json:"consumed"`
		} `json:"energy"`
	} `json:"statistics"`
	Step struct { // This represents the specific step ID and name
		ID struct {
			JobID  uint64 `json:"job_id"`
			StepID string `json:"step_id"` // "batch", "0", "extern" etc.
		} `json:"id"`
		Name string `json:"name"` // "batch", "extern"
	} `json:"step"`
	Task struct {
		Distribution string `json:"distribution"`
	} `json:"task"`
	Tres StepTres `json:"tres"` // Step-specific TRES
}

// TimeMetrics is a common struct for time details that might be reused
type TimeMetrics struct {
	Elapsed    uint64              `json:"elapsed"`
	End        uint64              `json:"end"`
	Start      uint64              `json:"start"`
	Suspended  uint64              `json:"suspended"`
	System     SystemUserTotalTime `json:"system"`
	Total      SystemUserTotalTime `json:"total"`
	User       SystemUserTotalTime `json:"user"`
	Eligible   uint64              `json:"eligible"`   // Only in job level
	Submission uint64              `json:"submission"` // Only in job level
	Limit      struct { // Only in job level
		Set      bool  `json:"set"`
		Infinite bool  `json:"infinite"`
		Number   int32 `json:"number"`
	} `json:"limit"`
}

// SystemUserTotalTime is for system, user, and total time breakdowns
type SystemUserTotalTime struct {
	Seconds      uint64 `json:"seconds"`
	Microseconds uint32 `json:"microseconds"`
}

// StepTres represents the tres object inside a job step.
// It has 'requested' and 'consumed' which are further nested.
type StepTres struct {
	Requested StepTresDetail `json:"requested"`
	Consumed  StepTresDetail `json:"consumed"`
	Allocated []TresItem     `json:"allocated"` // Allocated is simpler at step level
}

// StepTresDetail represents max, min, average, total for step TRES.
type StepTresDetail struct {
	Max     []StepTresItem `json:"max"`
	Min     []StepTresItem `json:"min"`
	Average []StepTresItem `json:"average"`
	Total   []StepTresItem `json:"total"`
}

// StepTresItem represents a single TRES entry at the step level,
// which includes 'task' and 'node' information for usage.
type StepTresItem struct {
	Type  string `json:"type"`
	Name  string `json:"name"`
	ID    int    `json:"id"`
	Count int64  `json:"count"` // Use int64 due to potential negative values or large numbers
	Task  int    `json:"task"`  // Task ID within the step for which this TRES was recorded
	Node  string `json:"node"`  // Node name for which this TRES was recorded
}
