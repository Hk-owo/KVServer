package integration_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvpb "KVServer/api/kv"
)

// ─────────────────────────────────────────────
// 集群生命周期辅助
// ─────────────────────────────────────────────

type clusterNode struct {
	id       int
	grpcAddr string
	dataDir  string
	cmd      *exec.Cmd
}

// startCluster 启动三节点集群，返回各节点描述及清理函数。
// 假设二进制已编译到 ./bin/kvserver，配置文件在 ./configs/configN.yaml。
func startCluster(t *testing.T) ([]*clusterNode, func()) {
	t.Helper()

	nodes := []*clusterNode{
		{id: 1, grpcAddr: "localhost:50051", dataDir: t.TempDir()},
		{id: 2, grpcAddr: "localhost:50052", dataDir: t.TempDir()},
		{id: 3, grpcAddr: "localhost:50053", dataDir: t.TempDir()},
	}

	binary := binaryPath(t)

	root := projectRoot(t)
	for _, n := range nodes {
		cfgFile := filepath.Join(root, fmt.Sprintf("configs/config%d.yaml", n.id))
		cmd := exec.Command(binary, "--config", cfgFile)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Start(); err != nil {
			t.Fatalf("启动节点 %d 失败: %v", n.id, err)
		}
		n.cmd = cmd
	}

	// 等待集群选出 Leader
	time.Sleep(2 * time.Second)
	waitForLeader(t, nodes, 10*time.Second)

	cleanup := func() {
		for _, n := range nodes {
			if n.cmd != nil && n.cmd.Process != nil {
				_ = n.cmd.Process.Kill()
				_ = n.cmd.Wait()
			}
		}
	}
	return nodes, cleanup
}

// binaryPath 找到或编译测试用的服务器二进制。
func binaryPath(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(os.TempDir(), "kvserver_test_bin")
	// 每次都重新编译，避免用到旧版本
	t.Log("编译二进制 …")
	root := projectRoot(t)
	out, err := exec.Command("go", "build", "-o", bin, filepath.Join(root, "cmd/server")).CombinedOutput()
	if err != nil {
		t.Fatalf("编译失败: %v\n%s", err, out)
	}
	return bin
}

// kvClient 建立到指定地址的 gRPC 连接。
func kvClient(t *testing.T, addr string) (kvpb.KVClient, func()) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("连接 %s 失败: %v", addr, err)
	}
	return kvpb.NewKVClient(conn), func() { conn.Close() }
}

// waitForLeader 轮询直到至少一个节点可以成功写入（即 Leader 已选出）。
func waitForLeader(t *testing.T, nodes []*clusterNode, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			cli, close := kvClient(t, n.grpcAddr)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			_, err := cli.Set(ctx, &kvpb.SetRequest{Key: "__probe__", Value: "1"})
			cancel()
			close()
			if err == nil {
				t.Logf("Leader 就绪（节点 %d）", n.id)
				return
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatal("超时：集群未能在规定时间内选出 Leader")
}

// leaderClient 返回当前能成功写入的节点客户端。
func leaderClient(t *testing.T, nodes []*clusterNode) (kvpb.KVClient, func()) {
	t.Helper()
	for _, n := range nodes {
		cli, close := kvClient(t, n.grpcAddr)
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, err := cli.Set(ctx, &kvpb.SetRequest{Key: "__probe__", Value: "1"})
		cancel()
		if err == nil {
			return cli, close
		}
		close()
	}
	t.Fatal("找不到可用 Leader")
	return nil, nil
}

func projectRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取工作目录失败: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("找不到 go.mod，请确认测试在项目目录下运行")
		}
		dir = parent
	}
}

// ─────────────────────────────────────────────
// 测试用例
// ─────────────────────────────────────────────

// TestSnapshot_LocalTrigger 验证本地快照触发（日志超 1000 条）后数据仍完整。
func TestSnapshot_LocalTrigger(t *testing.T) {
	nodes, cleanup := startCluster(t)
	defer cleanup()

	cli, closeCli := leaderClient(t, nodes)
	defer closeCli()

	const total = 1100 // 超过 applyLoop 里的 1000 阈值

	t.Logf("写入 %d 条记录，触发本地快照 …", total)
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("key-%04d", i)
		val := fmt.Sprintf("val-%04d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := cli.Set(ctx, &kvpb.SetRequest{Key: key, Value: val})
		cancel()
		if err != nil {
			t.Fatalf("Set key=%s 失败: %v", key, err)
		}
	}

	// 等待 applyLoop 完成快照
	time.Sleep(2 * time.Second)

	t.Log("验证部分 key 仍可读 …")
	for _, i := range []int{0, 499, 999, 1099} {
		key := fmt.Sprintf("key-%04d", i)
		want := fmt.Sprintf("val-%04d", i)
		assertGet(t, cli, key, want)
	}
}

// TestSnapshot_InstallSnapshot 验证落后节点通过 InstallSnapshot 追上数据。
func TestSnapshot_InstallSnapshot(t *testing.T) {
	nodes, cleanup := startCluster(t)
	defer cleanup()

	// ① 停掉 Follower 节点 3
	follower := nodes[2]
	t.Logf("停止节点 %d …", follower.id)
	_ = follower.cmd.Process.Kill()
	_ = follower.cmd.Wait()
	follower.cmd = nil

	waitForLeader(t, nodes[:2], 30*time.Second)
	// ② 在剩余两节点上写入足够多数据，使日志被截断（触发快照）
	var cli kvpb.KVClient
	var closeCli func()
	defer func() {
		if closeCli != nil {
			closeCli()
		}
	}()

	const total = 1100
	t.Logf("写入 %d 条记录 …", total)
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("snap-key-%04d", i)
		val := fmt.Sprintf("snap-val-%04d", i)

		// 加重试，Leader 切换时重新找
		for retry := 0; retry < 10; retry++ {
			cli, closeCli = leaderClient(t, nodes[:2])
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := cli.Set(ctx, &kvpb.SetRequest{Key: key, Value: val})
			cancel()
			if err == nil {
				break
			}
			if retry == 9 {
				t.Fatalf("Set key=%s 失败: %v", key, err)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}

	// 等待快照生成
	time.Sleep(3 * time.Second)

	// ③ 重启节点 3
	t.Logf("重启节点 %d …", follower.id)
	binary := binaryPath(t)
	root := projectRoot(t)
	cfgFile := filepath.Join(root, fmt.Sprintf("configs/config%d.yaml", follower.id))
	cmd := exec.Command(binary, "--config", cfgFile)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("重启节点 %d 失败: %v", follower.id, err)
	}
	follower.cmd = cmd

	// ④ 等待 InstallSnapshot 完成（Leader 将快照推给 Follower）
	time.Sleep(15 * time.Second)

	// ⑤ 从节点 3 读取，验证数据已同步
	followerCli, closeFollower := kvClient(t, follower.grpcAddr)
	defer closeFollower()

	t.Log("从恢复节点验证数据完整性 …")
	for _, i := range []int{0, 500, 1000, 1099} {
		key := fmt.Sprintf("snap-key-%04d", i)
		want := fmt.Sprintf("snap-val-%04d", i)
		assertGet(t, followerCli, key, want)
	}
}

// TestSnapshot_RestartRecovery 验证节点重启后通过持久化快照恢复数据。
func TestSnapshot_RestartRecovery(t *testing.T) {
	nodes, cleanup := startCluster(t)
	defer cleanup()

	cli, closeCli := leaderClient(t, nodes)
	defer closeCli()

	// 写入并等待快照
	const total = 1100
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("restart-key-%04d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := cli.Set(ctx, &kvpb.SetRequest{Key: key, Value: key})
		cancel()
		if err != nil {
			t.Fatalf("Set 失败: %v", err)
		}
	}
	closeCli()

	time.Sleep(3 * time.Second)

	// 重启整个集群
	t.Log("重启全部节点 …")
	for _, n := range nodes {
		_ = n.cmd.Process.Kill()
		_ = n.cmd.Wait()
	}
	time.Sleep(500 * time.Millisecond)

	binary := binaryPath(t)
	for _, n := range nodes {
		root := projectRoot(t)
		cfgFile := filepath.Join(root, fmt.Sprintf("configs/config%d.yaml", n.id))
		cmd := exec.Command(binary, "--config", cfgFile)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("重启节点 %d 失败: %v", n.id, err)
		}
		n.cmd = cmd
	}

	waitForLeader(t, nodes, 15*time.Second)

	newCli, closeNew := leaderClient(t, nodes)
	defer closeNew()

	t.Log("验证重启后数据完整性 …")
	for _, i := range []int{0, 500, 1000, 1099} {
		key := fmt.Sprintf("restart-key-%04d", i)
		assertGet(t, newCli, key, key)
	}
}

// TestSnapshot_DataConsistency 写入后从所有节点读取，验证各节点数据一致。
func TestSnapshot_DataConsistency(t *testing.T) {
	nodes, cleanup := startCluster(t)
	defer cleanup()

	cli, closeCli := leaderClient(t, nodes)
	defer closeCli()

	keys := map[string]string{
		"alpha": "1",
		"beta":  "2",
		"gamma": "3",
	}
	for k, v := range keys {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := cli.Set(ctx, &kvpb.SetRequest{Key: k, Value: v})
		cancel()
		if err != nil {
			t.Fatalf("Set %s 失败: %v", k, err)
		}
	}

	// 给 Follower 一点追赶时间
	time.Sleep(500 * time.Millisecond)

	for _, n := range nodes {
		nodeCli, close := kvClient(t, n.grpcAddr)
		t.Logf("── 节点 %d ──", n.id)
		for k, want := range keys {
			assertGet(t, nodeCli, k, want)
		}
		close()
	}
}

// ─────────────────────────────────────────────
// 断言辅助
// ─────────────────────────────────────────────

func assertGet(t *testing.T, cli kvpb.KVClient, key, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := cli.Get(ctx, &kvpb.GetRequest{Key: key})
	if err != nil {
		t.Errorf("Get(%s) 报错: %v", key, err)
		return
	}
	if resp.Value != want {
		t.Errorf("Get(%s) = %q, want %q", key, resp.Value, want)
	}
}
