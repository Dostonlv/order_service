package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/go-redis/cache/v9"
	"gitlab.com/swiftorder/order_service/storage"
)

type cacheRepo struct {
	cache *cache.Cache
}

func NewUserRedisRepo(cache *cache.Cache) storage.CacheI {
	return &cacheRepo{cache: cache}
}

func (u cacheRepo) Create(ctx context.Context, key string, obj interface{}, ttl time.Duration) error {
	if err := u.cache.Set(&cache.Item{
		Ctx:   ctx,
		Key:   key,
		Value: obj,
		TTL:   ttl,
	}); err != nil {
		return fmt.Errorf("redis cache set: %w", err)
	}
	return nil
}

func (u cacheRepo) Get(ctx context.Context, key string, dest interface{}) (bool, error) {
	err := u.cache.Get(ctx, key, dest)
	if err != nil {
		if err == cache.ErrCacheMiss {
			return false, nil
		}
		return false, fmt.Errorf("redis cache get: %w", err)
	}
	return true, nil
}

func (u cacheRepo) Delete(ctx context.Context, key string) error {
	if err := u.cache.Delete(ctx, key); err != nil {
		return fmt.Errorf("redis cache delete: %w", err)
	}
	return nil
}
