package util

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-redis/redis/v8"
)

// ParseRedisAddr parses Redis connection string and returns address and database number
// Supports both URL format (redis://host:port/db) and simple format (host:port/db)
func ParseRedisAddr(addr string) (string, int) {
	var db int
	if strings.HasPrefix(addr, "redis://") {
		// Parse URL to get database number
		u, err := url.Parse(addr)
		if err == nil {
			// Remove database number from path
			path := strings.TrimPrefix(u.Path, "/")
			if path != "" {
				db, _ = strconv.Atoi(path)
			}
			// Reconstruct address without database number
			return fmt.Sprintf("%s:%s", u.Hostname(), u.Port()), db
		}
	} else if strings.Contains(addr, "/") {
		// Handle non-URL format with database number (e.g., "host:port/db")
		parts := strings.Split(addr, "/")
		if len(parts) > 1 {
			db, _ = strconv.Atoi(parts[1])
			return parts[0], db
		}
	}
	return addr, db
}

func GetRedisCountDataByKey(rdb redis.UniversalClient, key string) (int64, error) {
	countStr, err := rdb.Get(context.Background(), key).Result()
	if err != nil {
		return 0, errors.New("there is no count data")
	}
	count, err := strconv.ParseInt(countStr, 10, 64)
	if err != nil {
		return 0, errors.New("the count is invalid")
	}
	return count, nil
}
