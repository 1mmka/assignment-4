package middleware

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func RateLimiterInterceptor(rdb *redis.Client) grpc.UnaryServerInterceptor {
	rpm := 100
	if v := os.Getenv("RATE_LIMIT_RPM"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rpm = n
		}
	}

	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		clientIP := "unknown"
		if p, ok := peer.FromContext(ctx); ok {
			clientIP = p.Addr.String()
		}

		key := fmt.Sprintf("rate_limit:%s", clientIP)
		now := time.Now()
		windowStart := now.Add(-time.Minute).UnixMilli()

		pipe := rdb.Pipeline()
		pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%d", windowStart))
		pipe.ZAdd(ctx, key, redis.Z{Score: float64(now.UnixMilli()), Member: now.UnixNano()})
		pipe.ZCard(ctx, key)
		pipe.Expire(ctx, key, time.Minute)
		results, err := pipe.Exec(ctx)
		if err != nil {
			log.Printf("rate limiter: redis error: %v - allowing request", err)
			return handler(ctx, req)
		}

		count := results[2].(*redis.IntCmd).Val()
		if int(count) > rpm {
			return nil, status.Errorf(codes.ResourceExhausted,
				"rate limit exceeded: max %d requests per minute, retry after %d seconds",
				rpm, 60)
		}

		return handler(ctx, req)
	}
}
