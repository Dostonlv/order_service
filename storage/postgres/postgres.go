package postgres

import (
	"context"
	"fmt"

	"github.com/go-redis/cache/v9"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opentracing/opentracing-go"
	goRedis "github.com/redis/go-redis/v9"
	"gitlab.com/swiftorder/order_service/config"
	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/storage"
	"gitlab.com/swiftorder/order_service/storage/redis"
)

type Store struct {
	db        *Pool
	cfg       *config.Config
	redis     *cache.Cache
	redisRepo storage.CacheI
	log       logger.Logger
	orderRepo storage.OrderI
	outboxRepo storage.OutboxI
}
type Pool struct {
	db *pgxpool.Pool
}

func NewPostgres(ctx context.Context, cfg config.Config, log logger.Logger) (storage.StorageI, error) {
	config, err := pgxpool.ParseConfig(fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=disable",
		cfg.PostgresUser,
		cfg.PostgresPassword,
		cfg.PostgresHost,
		cfg.PostgresPort,
		cfg.PostgresDatabase,
	))
	if err != nil {
		return nil, err
	}

	config.MaxConns = int32(cfg.MaxConnections)

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	err = pool.Ping(ctx)
	if err != nil {
		return nil, err
	}

	dbPool := &Pool{
		db: pool,
	}
	redisClient := goRedis.NewClient(&goRedis.Options{
		Addr:     fmt.Sprintf("%s:%d", cfg.RedisHost, cfg.RedisPort),
		Password: cfg.RedisPassword,
		DB:       3,
	})
	redisCache := cache.New(&cache.Options{
		Redis: redisClient,
	})

	outboxRepo := NewOutboxRepo(dbPool)
	cacheRepo := redis.NewUserRedisRepo(redisCache)

	store := &Store{
		db:         dbPool,
		log:        log,
		redis:      redisCache,
		redisRepo:  cacheRepo,
		outboxRepo: outboxRepo,
		cfg:        &cfg,
	}
	store.orderRepo = NewOrderRepo(dbPool, outboxRepo)

	return store, err
}

func (s *Store) OrderI() storage.OrderI {
	return s.orderRepo
}

func (s *Store) OutboxI() storage.OutboxI {
	return s.outboxRepo
}

func (s *Store) BeginTx(ctx context.Context) (pgx.Tx, error) {
	return s.db.BeginTx(ctx, pgx.TxOptions{})
}

func (s *Store) CacheI() storage.CacheI {
	return s.redisRepo
}

func (s *Store) CloseDB() {
	s.db.db.Close()
}
func (b *Pool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	span, ctx := opentracing.StartSpanFromContext(ctx, "pgx.QueryRow")
	defer span.Finish()
	span.SetTag("sql", sql)
	span.SetTag("args", args)

	return b.db.QueryRow(ctx, sql, args...)
}

func (b *Pool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	span, ctx := opentracing.StartSpanFromContext(ctx, "pgx.Query")
	defer span.Finish()
	span.SetTag("sql", sql)
	span.SetTag("args", args)

	return b.db.Query(ctx, sql, args...)
}

func (b *Pool) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	span, ctx := opentracing.StartSpanFromContext(ctx, "pgx.Exec")
	defer span.Finish()
	span.SetTag("sql", sql)
	span.SetTag("args", arguments)

	return b.db.Exec(ctx, sql, arguments...)
}

func (b *Pool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
    span, ctx := opentracing.StartSpanFromContext(ctx, "pgx.BeginTx")
    defer span.Finish()

    return b.db.BeginTx(ctx, opts) 
}