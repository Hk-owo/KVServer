package main

import (
	"context"
	"fmt"
	"log"
	"time"

	pb "KVServer/api/kv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 集群中任意节点的 gRPC 地址（请根据实际部署修改）
var addrs = []string{
	"localhost:50051",
	"localhost:50052",
	"localhost:50053",
}

func main() {
	// 1. 找到 Leader（能成功写入的就是 Leader）
	leaderAddr, cli, err := findLeader()
	if err != nil {
		log.Fatalf("找不到 Leader: %v", err)
	}
	fmt.Println("Leader:", leaderAddr)

	// 2. 写数据（必须通过 Leader）
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = cli.Set(ctx, &pb.SetRequest{Key: "foo", Value: "bar"})
	cancel()
	if err != nil {
		log.Fatalf("Set 失败: %v", err)
	}
	fmt.Println("Set foo=bar ok")

	// 3. 读数据（可以连任意节点）
	fmt.Println("\n从各节点读取 foo:")
	for _, addr := range addrs {
		val, err := get(addr, "foo")
		if err != nil {
			fmt.Printf("  从 %s 读失败: %v\n", addr, err)
			continue
		}
		fmt.Printf("  从 %s 读到: foo=%s\n", addr, val)
	}

	// 4. 删数据（必须通过 Leader）
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = cli.Delete(ctx, &pb.DeleteRequest{Key: "foo"})
	cancel()
	if err != nil {
		log.Fatalf("Delete 失败: %v", err)
	}
	fmt.Println("\nDelete foo ok")

	// 5. 再次读取，验证删除
	fmt.Println("\n删除后从各节点读取 foo:")
	for _, addr := range addrs {
		val, err := get(addr, "foo")
		if err != nil {
			fmt.Printf("  从 %s 读失败: %v\n", addr, err)
			continue
		}
		fmt.Printf("  从 %s 读到: foo=%s\n", addr, val)
	}
}

// findLeader 轮询各节点，返回第一个能成功 Set 的客户端
func findLeader() (string, pb.KVClient, error) {
	for _, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		cli := pb.NewKVClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, err = cli.Set(ctx, &pb.SetRequest{Key: "__probe__", Value: "1"})
		cancel()
		if err == nil {
			return addr, cli, nil
		}
		conn.Close()
	}
	return "", nil, fmt.Errorf("no leader available")
}

func get(addr, key string) (string, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	resp, err := pb.NewKVClient(conn).Get(ctx, &pb.GetRequest{Key: key})
	if err != nil {
		return "", err
	}
	if !resp.Ok {
		return "", fmt.Errorf("error: %s", resp.Error)
	}
	return resp.Value, nil
}
