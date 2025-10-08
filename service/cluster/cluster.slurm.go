package cluster

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/dhK98/m_agent_pModel/pkg/errorType"
	"github.com/dhK98/m_agent_pModel/pkg/logger"
	"github.com/dhK98/m_agent_pModel/pkg/toPtr"
	"github.com/dhK98/m_agent_pModel/service/cluster/pb"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

func (cluster *Cluster) getEtcHosts() map[string]string {
	hostsMap := make(map[string]string)
	filePath := getHostsFilePath()

	file, err := os.Open(filePath)
	if err != nil {
		log.Printf("Error opening hosts file %s: %v", filePath, err)
		return hostsMap
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			log.Printf("Error closing hosts file %s: %v", filePath, err)
		}
	}(file)

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		line = strings.TrimSpace(line)

		if len(line) == 0 || strings.HasPrefix(line, "#") {
			continue
		}

		if idx := strings.Index(line, "#"); idx != -1 {
			line = line[:idx]
		}
		line = strings.TrimSpace(line)

		parts := strings.Fields(line)

		if len(parts) >= 2 {
			ip := parts[0]

			for i := 1; i < len(parts); i++ {
				hostname := parts[i]
				hostsMap[strings.ToLower(hostname)] = ip
			}
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading hosts file: %v", err)
	}

	return hostsMap
}

func getHostsFilePath() string {
	switch runtime.GOOS {
	case "windows":
		return "C:\\Windows\\System32\\drivers\\etc\\hosts"
	case "linux", "darwin": // Linux, macOS
		return "/etc/hosts"
	default:
		log.Printf("Warning: Unsupported OS '%s', defaulting to /etc/hosts", runtime.GOOS)
		return "/etc/hosts"
	}
}

func (cluster *Cluster) transformNodeType(
	ch chan *pb.Node,
	node JsonNode,
	hostMap map[string]string,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	var ip = node.Address
	if ip == "" {
		if foundIP := hostMap[strings.ToLower(node.Hostname)]; foundIP != "" {
			ip = foundIP
		} else {
			log.Printf("Warning: Node %s has no address from Slurm and no entry in /etc/hosts. IP will be empty.", node.Hostname)
		}
	}

	var tempStateSlice []string

	for _, stateData := range node.State {
		tempStateSlice = append(tempStateSlice, stateData)
	}

	var state = strings.Join(tempStateSlice, "+")

	newNode := &pb.Node{
		Os:             node.Os,
		Ip:             ip,
		Hostname:       node.Hostname,
		CPUs:           node.Cpus,
		Gres:           node.Gres,
		CoresPerSocket: node.Sockets,
		ThreadsPerCore: node.Threads,
		RealMemory:     node.RealMemory,
		State:          state,
		Version:        node.Version,
	}
	ch <- newNode
}

func (cluster *Cluster) getNodesMap(resultChan chan map[string]*pb.Node, errorChan chan errorType.ChannelError, hostMap map[string]string) {
	defer close(resultChan)
	defer close(errorChan)

	cmd := exec.Command("/usr/local/bin/scontrol", "show", "nodes", "--json")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[slurm command errorType]: %v", err.Error()))
		errorChan <- errorType.ChannelError{
			GenerationError: true,
			ErrorMessage:    err.Error(),
		}
		return
	}

	var ParsedJsonNodesResult JsonNodesResult
	err = json.Unmarshal(stdout.Bytes(), &ParsedJsonNodesResult)
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[slurm command errorType]: %v", err.Error()))
		errorChan <- errorType.ChannelError{
			GenerationError: true,
			ErrorMessage:    err.Error(),
		}
		return
	}

	nodeMap := make(map[string]*pb.Node)
	transformNodeTypeChannel := make(chan *pb.Node, len(ParsedJsonNodesResult.Nodes))

	var wg sync.WaitGroup

	for _, node := range ParsedJsonNodesResult.Nodes {
		wg.Add(1)
		nodeCopy := node
		go cluster.transformNodeType(transformNodeTypeChannel, nodeCopy, hostMap, &wg) // WaitGroup 포인터 전달
	}

	go func() {
		wg.Wait()
		close(transformNodeTypeChannel)
	}()

	for data := range transformNodeTypeChannel {
		nodeMap[data.Hostname] = data
	}

	resultChan <- nodeMap
}

func (cluster *Cluster) getPartitionsArray(ch chan []JsonPartition, errorChan chan errorType.ChannelError) {
	defer close(ch)
	defer close(errorChan)

	cmd := exec.Command("/usr/local/bin/scontrol", "show", "partitions", "--json")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[slurm command errorType]: %v", err.Error()))
		errorChan <- errorType.ChannelError{
			GenerationError: true,
			ErrorMessage:    err.Error(),
		}
		return
	}

	var parsedJsonPartitionsResult JsonPartitionsResult
	err = json.Unmarshal(stdout.Bytes(), &parsedJsonPartitionsResult)
	if err != nil {
		logger.Log().Error(fmt.Sprintf("[slurm command errorType]: %v", err.Error()))
		errorChan <- errorType.ChannelError{
			GenerationError: true,
			ErrorMessage:    err.Error(),
		}
		return
	}
	ch <- parsedJsonPartitionsResult.Partitions
}

func (cluster *Cluster) getPartition(wg *sync.WaitGroup, ch chan *pb.Partition, partition JsonPartition, nodeList map[string]*pb.Node) {
	defer wg.Done()
	var maxTime string
	var state string

	cmd := exec.Command("scontrol", "show", "partition", partition.Name)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		state = "UNKNOWN"
	}

	lines := strings.Split(stdout.String(), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "State=") {
			parts := strings.SplitN(line, "=", 2)
			if len(parts) == 2 {
				state = strings.Split(strings.TrimSpace(parts[1]), " ")[0]
			}
		}
	}

	if partition.Defaults.Time.Set {
		maxTime = strconv.FormatInt(partition.Defaults.Time.Number, 10)
	} else {
		if partition.Defaults.Time.Infinite {
			maxTime = "INFINITE"
		} else {
			maxTime = "UNLIMITED"
		}
	}

	raw := strings.Split(partition.Nodes.Configured, ",")
	nodeInPartition := make([]string, 0, len(raw))
	for _, h := range raw {
		h = strings.TrimSpace(h)
		if h != "" {
			nodeInPartition = append(nodeInPartition, h)
		}
	}

	nodesResult := make([]*pb.Node, 0)
	for _, node := range nodeInPartition {
		if _, ok := nodeList[node]; ok {
			nodesResult = append(nodesResult, nodeList[node])
		}
	}

	partitionResult := &pb.Partition{
		Name:      partition.Name,
		MaxTime:   maxTime,
		TotalNode: partition.Nodes.Total,
		Nodes:     nodesResult,
		State:     state,
	}

	ch <- partitionResult
}

func (cluster *Cluster) collectSlurmClusterInfo() *pb.CollectSlurmClusterInfoResponse {

	hostMap := cluster.getEtcHosts()

	nodesInfoResultChannel := make(chan map[string]*pb.Node, 1)
	nodesInfoErrorChannel := make(chan errorType.ChannelError, 1)
	go cluster.getNodesMap(nodesInfoResultChannel, nodesInfoErrorChannel, hostMap)
	var nodeList map[string]*pb.Node
	select {
	case nodeMap, ok := <-nodesInfoResultChannel:
		if !ok {
			return &pb.CollectSlurmClusterInfoResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[Agent internal errorType]"),
			}
		}
		nodeList = nodeMap
	case err := <-nodesInfoErrorChannel:
		return &pb.CollectSlurmClusterInfoResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("[internal errorType] %v:%v", err.GenerationError, err.ErrorMessage),
		}
	}

	partitionsArrayChannel := make(chan []JsonPartition)
	partitionsErrorChannel := make(chan errorType.ChannelError, 1)
	go cluster.getPartitionsArray(partitionsArrayChannel, partitionsErrorChannel)

	var partitionsArray []JsonPartition

	select {
	case partitions, ok := <-partitionsArrayChannel:
		if !ok {
			return &pb.CollectSlurmClusterInfoResponse{
				Valid:   toPtr.Ptr(false),
				Message: fmt.Sprintf("[internal errorType"),
			}
		}
		partitionsArray = partitions
	case err := <-partitionsErrorChannel:
		return &pb.CollectSlurmClusterInfoResponse{
			Valid:   toPtr.Ptr(false),
			Message: fmt.Sprintf("[internal errorType] %v:%v", err.GenerationError, err.ErrorMessage),
		}
	}

	partitionInfoResultChannel := make(chan *pb.Partition, len(partitionsArray))

	var partitionWaitGroup sync.WaitGroup

	for _, partition := range partitionsArray {
		partitionWaitGroup.Add(1)
		go cluster.getPartition(&partitionWaitGroup, partitionInfoResultChannel, partition, nodeList)
	}

	partitionWaitGroup.Wait()
	close(partitionInfoResultChannel)

	var partitionList []*pb.Partition
	for p := range partitionInfoResultChannel {
		partitionList = append(partitionList, p)
	}
	return &pb.CollectSlurmClusterInfoResponse{
		Valid:      toPtr.Ptr(true),
		Partitions: partitionList,
	}
}

func (cluster *Cluster) execSacctmgr(command []string) (string, []byte, error) {
	cmd := exec.Command("/usr/local/bin/sacctmgr", command...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		errMsg := fmt.Sprintf("Error executing sacctmgr command '%s': %v, Stderr: %s",
			strings.Join(command, " "), err, stderr.String())

		if strings.Contains(errMsg, "Permission denied") || strings.Contains(errMsg, "Access denied") {
			return "", []byte{}, fmt.Errorf("[Sacctmgr] Permission Denied: Insufficient privileges to run the command. (%s)", errMsg)
		}
		if strings.Contains(errMsg, "no such file or directory") {
			return "", []byte{}, fmt.Errorf("[Sacctmgr] Binary Not Found: 'sacctmgr' executable not found at /usr/local/bin/sacctmgr. Please check the path. (%s)", errMsg)
		}

		return "", []byte{}, fmt.Errorf(errMsg)
	}

	output := stdout.String()

	return output, stdout.Bytes(), nil
}

func (cluster *Cluster) createSlurmAccount(accountName, description, organization string) *pb.CreateSlurmAccountResponse {
	commandArgs := []string{
		"add",
		"account",
		accountName,
	}
	if description != "" {
		commandArgs = append(commandArgs, fmt.Sprintf("Description=\"%s\"", description))
	}
	if organization != "" {
		commandArgs = append(commandArgs, fmt.Sprintf("Organization=\"%s\"", organization))
	}
	commandArgs = append(commandArgs, "-i")

	output, _, err := cluster.execSacctmgr(commandArgs)
	if err != nil {
		errorMessage := err.Error()

		if strings.Contains(errorMessage, "Unable to contact slurmdbd") || strings.Contains(errorMessage, "Connection refused") {
			return &pb.CreateSlurmAccountResponse{
				IsSuccess: toPtr.Ptr(false),
				Message:   fmt.Sprintf("[Sacctmgr] SlurmDBd Connection Issue: Could not connect to the Slurm database. (%s)", errorMessage),
			}
		}

		return &pb.CreateSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Failed: %s", errorMessage),
		}
	}

	if strings.Contains(output, "Nothing new added.") {
		return &pb.CreateSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Account '%s' already exists.", accountName),
		}
	}
	if strings.Contains(output, "Adding Account") && strings.Contains(output, "Settings") {
		return &pb.CreateSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(true),
			Message:   fmt.Sprintf("[Sacctmgr] Account '%s' created successfully.", accountName),
		}
	}

	return &pb.CreateSlurmAccountResponse{
		IsSuccess: toPtr.Ptr(false),
		Message:   fmt.Sprintf("[Sacctmgr] Unexpected Response: %s", output),
	}
}

func (cluster *Cluster) deleteSlurmAccount(accountName string) *pb.DeleteSlurmAccountResponse {
	commandArgs := []string{
		"delete",
		"account",
		"where",
		fmt.Sprintf("name=\"%s\"", accountName),
		"-i",
	}

	output, _, err := cluster.execSacctmgr(commandArgs)
	if err != nil {
		errorMessage := err.Error()

		if strings.Contains(errorMessage, "Unable to contact slurmdbd") || strings.Contains(errorMessage, "Connection refused") {
			return &pb.DeleteSlurmAccountResponse{
				IsSuccess: toPtr.Ptr(false),
				Message:   fmt.Sprintf("[Sacctmgr] SlurmDBd Connection Issue: Could not connect to the Slurm database. (%s)", errorMessage),
			}
		}

		return &pb.DeleteSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Failed: %s", errorMessage),
		}
	}

	if strings.Contains(output, "Nothing deleted.") {
		return &pb.DeleteSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Account '%s' not exists.", accountName),
		}
	}
	if strings.Contains(output, "Deleting accounts...") && strings.Contains(output, accountName) {
		return &pb.DeleteSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(true),
			Message:   fmt.Sprintf("[Sacctmgr] Account '%s' deleted successfully.", accountName),
		}
	}

	return &pb.DeleteSlurmAccountResponse{
		IsSuccess: toPtr.Ptr(false),
		Message:   fmt.Sprintf("[Sacctmgr] Unexpected Response: %s", output),
	}
}

func (cluster *Cluster) searchSlurmAccount() *pb.SearchSlurmAccountResponse {
	commandArgs := []string{
		"show",
		"account",
		"--json",
	}

	_, stdout, err := cluster.execSacctmgr(commandArgs)
	if err != nil {
		errorMessage := err.Error()

		if strings.Contains(errorMessage, "Unable to contact slurmdbd") || strings.Contains(errorMessage, "Connection refused") {
			return &pb.SearchSlurmAccountResponse{
				IsSuccess: toPtr.Ptr(false),
				Message:   fmt.Sprintf("[Sacctmgr] SlurmDBd Connection Issue: Could not connect to the Slurm database. (%s)", errorMessage),
			}
		}

		return &pb.SearchSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Failed: %s", errorMessage),
		}
	}

	var searchAccountsResult SearchAccountsResult
	err = json.Unmarshal(stdout, &searchAccountsResult)
	if err != nil {
		return &pb.SearchSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmges] Json parsing Error: %s", stdout),
		}
	}

	if len(searchAccountsResult.Errors) > 0 {
		errorMessage := strings.Join(searchAccountsResult.Errors, "; ")

		return &pb.SearchSlurmAccountResponse{
			IsSuccess: toPtr.Ptr(false),
			Message:   fmt.Sprintf("[Sacctmgr] Error(s) encountered during search: %s", errorMessage),
		}
	}

	accounts := make([]*pb.Account, len(searchAccountsResult.Accounts))
	for idx, account := range searchAccountsResult.Accounts {
		accounts[idx] = &pb.Account{
			Name:         account.Name,
			Description:  account.Description,
			Organization: account.Organization,
		}
	}

	return &pb.SearchSlurmAccountResponse{
		IsSuccess: toPtr.Ptr(true),
		Accounts:  accounts,
	}
}

//func (cluster *Cluster) qosFiledGenerator(qos *pb.Qos) (qosName string, configs []string, err error) {
//	if qos.QosName == "" {
//		return "", nil, errors.New("qos.QosName is empty")
//	}
//	qosName = qos.QosName
//	//if qos.FairShare != 0 {
//	//	configString := fmt.Sprintf("FairShare=%d", qos.FairShare)
//	//	configs = append(configs, configString)
//	//}
//	if qos.GrpJobs != 0 {
//		configString := fmt.Sprintf("GrpJobs=%d", qos.GrpJobs)
//		configs = append(configs, configString)
//	}
//	if qos.GrpJobsAccrue != 0 {
//		configString := fmt.Sprintf("GrpJobsAccrue=%d", qos.GrpJobsAccrue)
//		configs = append(configs, configString)
//	}
//	if qos.GrpSubmitJobs != 0 {
//		configString := fmt.Sprintf("GrpSubmitJobs=%d", qos.GrpSubmitJobs)
//		configs = append(configs, configString)
//	}
//	if qos.GrpTres != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.GrpTres.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.GrpTres.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.GrpTres.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("GrpTRES=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//	if qos.GrpTresMins != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.GrpTresMins.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.GrpTresMins.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.GrpTresMins.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("GrpTRESMins=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//
//	if qos.GrpTresRunMins != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.GrpTresRunMins.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.GrpTresRunMins.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.GrpTresRunMins.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("GrpTRESRunMins=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//
//	if qos.GrpWall != "" {
//		configString := fmt.Sprintf("GrpWall=%s", qos.GrpWall)
//		configs = append(configs, configString)
//	}
//
//	if qos.MaxJobs != 0 {
//		configString := fmt.Sprintf("MaxJobs=%d", qos.MaxJobs)
//		configs = append(configs, configString)
//	}
//
//	//if qos.MaxJobsAccrue != 0 {
//	//	configString := fmt.Sprintf("MaxJobsAccrue=%d", qos.MaxJobsAccrue)
//	//	configs = append(configs, configString)
//	//}
//
//	if qos.MaxSubmitJobs != 0 {
//		configString := fmt.Sprintf("MaxSubmitJobs=%d", qos.MaxSubmitJobs)
//		configs = append(configs, configString)
//	}
//
//	if qos.MaxTresMinsPerJob != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.MaxTresMinsPerJob.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.MaxTresMinsPerJob.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.MaxTresMinsPerJob.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("MaxTRESMinsPerJob=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//
//	if qos.MaxTresPerJob != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.MaxTresPerJob.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.MaxTresPerJob.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.MaxTresPerJob.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("MaxTRESPerJob=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//
//	if qos.MaxTresPerNode != nil {
//		tresStrings := make([]string, 0)
//		if qos.GrpTres.Cpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("cpu=%d", qos.MaxTresPerNode.Cpu))
//		}
//		if qos.GrpTres.Mem != "" {
//			tresStrings = append(tresStrings, fmt.Sprintf("mem=%s", qos.MaxTresPerNode.Mem))
//		}
//		if qos.GrpTres.GresGpu != 0 {
//			tresStrings = append(tresStrings, fmt.Sprintf("gres/gpu=%d", qos.MaxTresPerNode.GresGpu))
//		}
//		if len(tresStrings) > 0 {
//			configString := fmt.Sprintf("MaxTRESPerNode=%s", strings.Join(tresStrings, ","))
//			configs = append(configs, configString)
//		}
//	}
//
//	if qos.MaxWallDurationPerJob != "" {
//		configString := fmt.Sprintf("MaxWallDurationPerJob=%s", qos.MaxWallDurationPerJob)
//		configs = append(configs, configString)
//	}
//
//	//if qos.MinPrioThreshold != 0 {
//	//	configString := fmt.Sprintf("MinPrioThreshold=%d", qos.MinPrioThreshold)
//	//	configs = append(configs, configString)
//	//}
//
//	return
//}
//
//func (cluster *Cluster) createSlurmQos(qos *pb.Qos) *pb.CreateSlurmQosResponse {
//
//	qosName, configs, err := cluster.qosFiledGenerator(qos)
//	if err != nil {
//		return &pb.CreateSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   err.Error(),
//		}
//	}
//	commandArgs := []string{
//		"add",
//		"qos",
//		qosName,
//	}
//	if len(configs) <= 0 {
//		return &pb.CreateSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   fmt.Sprintf("Qos %s is empty", qosName),
//		}
//	}
//	commandArgs = append(commandArgs, configs...)
//	commandArgs = append(commandArgs, "-i")
//
//	output, _, err := cluster.execSacctmgr(commandArgs)
//	if err != nil {
//		errorMessage := err.Error()
//
//		if strings.Contains(errorMessage, "Unable to contact slurmdbd") || strings.Contains(errorMessage, "Connection refused") {
//			return &pb.CreateSlurmQosResponse{
//				IsSuccess: toPtr.Ptr(false),
//				Message:   fmt.Sprintf("[Sacctmgr] SlurmDBd Connection Issue: Could not connect to the Slurm database. (%s)", errorMessage),
//			}
//		}
//
//		return &pb.CreateSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Failed: %s", errorMessage),
//		}
//	}
//
//	if strings.Contains(output, "Nothing new added.") {
//		return &pb.CreateSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   fmt.Sprintf("[Sacctmgr] Qos '%s' already exists.", qosName),
//		}
//	}
//
//	if strings.Contains(output, "Adding QOS") && strings.Contains(output, qosName) {
//		return &pb.CreateSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(true),
//			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Successful: %s", output),
//		}
//	}
//	return &pb.CreateSlurmQosResponse{
//		IsSuccess: toPtr.Ptr(false),
//		Message:   fmt.Sprintf("[Sacctmgr] Unexpected Response: %s", output),
//	}
//
//}

//func (cluster *Cluster) deleteSlurmQos(qosName string) *pb.DeleteSlurmQosResponse {
//	commandArgs := []string{
//		"delete",
//		"qos",
//		qosName,
//		"-i",
//	}
//
//	output, _, err := cluster.execSacctmgr(commandArgs)
//
//	if err != nil {
//		errorMessage := err.Error()
//
//		if strings.Contains(errorMessage, "Unable to contact slurmdbd") || strings.Contains(errorMessage, "Connection refused") {
//			return &pb.DeleteSlurmQosResponse{
//				IsSuccess: toPtr.Ptr(false),
//				Message:   fmt.Sprintf("[Sacctmgr] SlurmDBd Connection Issue: Could not connect to the Slurm database. (%s)", errorMessage),
//			}
//		}
//
//		return &pb.DeleteSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   fmt.Sprintf("[Sacctmgr] Command Execution Failed: %s", errorMessage),
//		}
//	}
//
//	if strings.Contains(output, "Nothing new added.") {
//		return &pb.DeleteSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(false),
//			Message:   fmt.Sprintf("[Sacctmgr] Qos '%s' does not exist.", qosName),
//		}
//	}
//
//	if strings.Contains(output, "Deleting QOS") && strings.Contains(output, qosName) {
//		return &pb.DeleteSlurmQosResponse{
//			IsSuccess: toPtr.Ptr(true),
//		}
//	}
//
//	return &pb.DeleteSlurmQosResponse{
//		IsSuccess: toPtr.Ptr(false),
//		Message:   fmt.Sprintf("[Sacctmgr] Unexpected Response: %s", output),
//	}
//}
