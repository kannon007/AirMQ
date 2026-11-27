package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/kannon007/AirMQ/pkg/server"
)

// ANSI color codes
const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorCyan   = "\033[36m"
	colorBold   = "\033[1m"
)

type StageResult struct {
	Name     string
	Passed   bool
	Duration time.Duration
	Details  string
}

func main() {
	skipBench := flag.Bool("skip-bench", false, "Skip the high-throughput performance smoke test")
	verbose := flag.Bool("verbose", false, "Print detailed command outputs")
	flag.Parse()

	fmt.Println()
	fmt.Println(colorBold + colorCyan + "================================================================================" + colorReset)
	fmt.Println(colorBold + colorCyan + "         MQTT Broker 工业级全量回归与协议一致性自动化测试套件                   " + colorReset)
	fmt.Println(colorBold + colorCyan + "================================================================================" + colorReset)
	fmt.Printf("开始时间: %s\n\n", time.Now().Format("2006-01-02 15:04:05"))

	startTime := time.Now()
	var results []StageResult
	allPassed := true

	// Stage 1: Build Verification
	fmt.Println(colorBold + "[1/4] 阶段一: 静态构建与全组件编译检查" + colorReset)
	res1 := runBuildCheck(*verbose)
	results = append(results, res1)
	if !res1.Passed {
		allPassed = false
	}

	// Stage 2: Full Repo Unit & Package Tests (./...)
	fmt.Println()
	fmt.Println(colorBold + "[2/4] 阶段二: 全仓库组件单元测试 (go test -count=1 ./...)" + colorReset)
	res2 := runUnitTests(*verbose)
	results = append(results, res2)
	if !res2.Passed {
		allPassed = false
	}

	// Stage 3: Full Server, Protocol & Transport Integration Tests
	fmt.Println()
	fmt.Println(colorBold + "[3/4] 阶段三: pkg/server 全量协议一致性 (MQTT 3.1.1/5.0)、传输加密 (TLS/WS/QUIC) 与集群测试" + colorReset)
	res3 := runProtocolTests(*verbose)
	results = append(results, res3)
	if !res3.Passed {
		allPassed = false
	}

	// Stage 4: High-Throughput Regression Smoke Test
	fmt.Println()
	if *skipBench {
		fmt.Println(colorYellow + "[4/4] 阶段四: 高并发高吞吐防丢压测 (已跳过: -skip-bench)" + colorReset)
		results = append(results, StageResult{
			Name:     "阶段四: 高吞吐防丢烟雾压测",
			Passed:   true,
			Duration: 0,
			Details:  "SKIPPED",
		})
	} else {
		fmt.Println(colorBold + "[4/4] 阶段四: 200,000 msg/s 高并发高吞吐防丢压测回归" + colorReset)
		res4 := runBenchSmoke(*verbose)
		results = append(results, res4)
		if !res4.Passed {
			allPassed = false
		}
	}

	// Test Report Dashboard
	totalDuration := time.Since(startTime)
	fmt.Println()
	fmt.Println(colorBold + "================================================================================" + colorReset)
	fmt.Println(colorBold + "                       测试回归结果仪表盘 (TEST DASHBOARD)                      " + colorReset)
	fmt.Println(colorBold + "================================================================================" + colorReset)
	fmt.Printf("%-35s | %-8s | %-12s | %s\n", "阶段名称", "状态", "耗时", "说明")
	fmt.Println("--------------------------------------------------------------------------------")

	for _, r := range results {
		statusStr := colorGreen + "[PASS]" + colorReset
		if !r.Passed {
			statusStr = colorRed + "[FAIL]" + colorReset
		} else if r.Details == "SKIPPED" {
			statusStr = colorYellow + "[SKIP]" + colorReset
		}
		fmt.Printf("%-31s | %s | %-12s | %s\n", r.Name, statusStr, r.Duration.Round(time.Millisecond), r.Details)
	}
	fmt.Println("--------------------------------------------------------------------------------")
	fmt.Printf("总计耗时: %s\n", totalDuration.Round(time.Millisecond))

	if allPassed {
		fmt.Println()
		fmt.Println(colorBold + colorGreen + ">>> 结论: 全部大版本测试用例 100% 验证通过! 代码质量达到发布标准! <<<" + colorReset)
		fmt.Println()
		os.Exit(0)
	} else {
		fmt.Println()
		fmt.Println(colorBold + colorRed + ">>> 结论: 存在未通过的测试阶段，请查看上方日志排查修复! <<<" + colorReset)
		fmt.Println()
		os.Exit(1)
	}
}

func runBuildCheck(verbose bool) StageResult {
	start := time.Now()
	tempDir, err := os.MkdirTemp("", "airmq-build-*")
	if err != nil {
		return StageResult{
			Name:     "阶段一: 静态构建编译检查",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("创建临时构建目录失败: %v", err),
		}
	}
	defer os.RemoveAll(tempDir)

	outDir := tempDir + string(os.PathSeparator)
	targets := []string{
		"./cmd/broker",
		"./tools/bench",
		"./tools/testsuite",
		"./examples/...",
	}

	for _, target := range targets {
		cmd := exec.Command("go", "build", "-o", outDir, target)
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		out, err := cmd.CombinedOutput()

		if err != nil {
			if verbose {
				fmt.Println(string(out))
			}
			return StageResult{
				Name:     "阶段一: 静态构建编译检查",
				Passed:   false,
				Duration: time.Since(start),
				Details:  fmt.Sprintf("构建失败: %s - %v", target, err),
			}
		}
	}

	return StageResult{
		Name:     "阶段一: 静态构建编译检查",
		Passed:   true,
		Duration: time.Since(start),
		Details:  "cmd/broker, tools/bench, tools/testsuite & examples/... 编译通过",
	}
}

func runUnitTests(verbose bool) StageResult {
	start := time.Now()
	cmd := exec.Command("go", "test", "-count=1", "./...")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	outStr := string(out)

	if verbose {
		fmt.Println(outStr)
	}

	if err != nil {
		return StageResult{
			Name:     "阶段二: 全仓库组件单元测试",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("go test ./... 失败: %v", err),
		}
	}

	return StageResult{
		Name:     "阶段二: 全仓库组件单元测试",
		Passed:   true,
		Duration: time.Since(start),
		Details:  "go test -count=1 ./... 100% 通过",
	}
}

func runProtocolTests(verbose bool) StageResult {
	start := time.Now()
	cmd := exec.Command("go", "test", "-v", "-count=1", "./pkg/server")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	outStr := string(out)

	if verbose {
		fmt.Println(outStr)
	}

	passCount := 0
	for _, line := range strings.Split(outStr, "\n") {
		if strings.HasPrefix(line, "--- PASS: Test") {
			passCount++
		}
	}

	if err != nil {
		return StageResult{
			Name:     "阶段三: pkg/server 全量集成与协议测试",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("测试失败 (已通过 %d 项): %v", passCount, err),
		}
	}

	return StageResult{
		Name:     "阶段三: pkg/server 全量集成与协议测试",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("pkg/server 全部 %d 个协议与传输集成测试 100%% 通过", passCount),
	}
}

func runBenchSmoke(verbose bool) StageResult {
	start := time.Now()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return StageResult{
			Name:     "阶段四: 高吞吐防丢烟雾压测",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("分配空闲端口失败: %v", err),
		}
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	gnetAddr := fmt.Sprintf("tcp://%s", addr)

	// 1. Start Broker in background
	srv := server.NewServer(server.Config{
		Addr:         gnetAddr,
		Multicore:    true,
		TCPKeepAlive: 30 * time.Second,
	}, nil, nil, nil)

	stopSrv := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}
	defer stopSrv()

	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- srv.Start()
	}()

	// Wait for broker port to become ready or startup failure
	ready := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case sErr := <-srvErrCh:
			return StageResult{
				Name:     "阶段四: 高吞吐防丢烟雾压测",
				Passed:   false,
				Duration: time.Since(start),
				Details:  fmt.Sprintf("Broker 启动失败: %v", sErr),
			}
		default:
		}
		c, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		return StageResult{
			Name:     "阶段四: 高吞吐防丢烟雾压测",
			Passed:   false,
			Duration: time.Since(start),
			Details:  "测试 Broker 端口监听启动超时",
		}
	}

	// 2. Run tools/bench in speed200k strict mode (20,000 messages smoke test)
	const expectedMsgs = 20000
	cmd := exec.Command("go", "run", "./tools/bench",
		"-scenario", "speed200k",
		"-broker", addr,
		"-conns", fmt.Sprintf("%d", expectedMsgs),
		"-pubs", "4",
		"-subs", "4",
		"-batch", "25",
		"-qos", "0",
		"-strict",
	)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")

	out, err := cmd.CombinedOutput()
	if verbose {
		fmt.Println(string(out))
	}

	ov := srv.GetOverview()
	if err != nil {
		return StageResult{
			Name:     "阶段四: 高吞吐防丢烟雾压测",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("压测进程退出异常 (recv=%d sent=%d): %v", ov.TotalMsgReceived, ov.TotalMsgSent, err),
		}
	}

	if ov.TotalMsgReceived < expectedMsgs || ov.TotalMsgSent < expectedMsgs {
		return StageResult{
			Name:     "阶段四: 高吞吐防丢烟雾压测",
			Passed:   false,
			Duration: time.Since(start),
			Details:  fmt.Sprintf("指标核验未达标: recv=%d sent=%d (expected >= %d)", ov.TotalMsgReceived, ov.TotalMsgSent, expectedMsgs),
		}
	}

	return StageResult{
		Name:     "阶段四: 高吞吐防丢烟雾压测",
		Passed:   true,
		Duration: time.Since(start),
		Details:  fmt.Sprintf("%d 条消息吞吐回归通过 (recv=%d, sent=%d)", expectedMsgs, ov.TotalMsgReceived, ov.TotalMsgSent),
	}
}
