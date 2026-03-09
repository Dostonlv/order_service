package config

import (
	"os"

	"github.com/joho/godotenv"
	"github.com/spf13/cast"
)

type Config struct {
	Environment      string
	ServiceName      string
	JaegerURL        string
	PostgresHost     string
	PostgresPort     int
	PostgresDatabase string
	PostgresPassword string
	PostgresUser     string
	LogLevel         string
	RPCPort          string

	CartServiceHost      string
	CartServicePort      string
	InventoryServiceHost string
	InventoryServicePort string

	KafkaHost          string
	KafkaPort          string
	KafkaSaslMechanism string
	KafkaSecProtocol   string
	KafkaUsername      string
	KafkaPassword      string

	CDN string

	MinioEndpoint       string
	MinioAccessKeyID    string
	MinioSecretAccesKey string
	MaxConnections      int
	RedisHost           string
	RedisPort           int
	RedisPassword       string
}

func Load() Config {
	if err := godotenv.Load(".env"); err != nil {
		_ = godotenv.Load("/app/.env")
	}
	c := Config{}

	c.Environment = cast.ToString(getOrReturnDefault("ENVIRONMENT", "develop"))
	c.ServiceName = cast.ToString(getOrReturnDefault("SERVICE_NAME", "order_service"))
	c.JaegerURL = cast.ToString(getOrReturnDefault("JAEGER_URL", "localhost:6831"))
	c.PostgresHost = cast.ToString(getOrReturnDefault("POSTGRES_HOST", "localhost"))
	c.PostgresPort = cast.ToInt(getOrReturnDefault("POSTGRES_PORT", 5434))
	c.PostgresDatabase = cast.ToString(getOrReturnDefault("POSTGRES_DATABASE", "order_service"))
	c.PostgresPassword = cast.ToString(getOrReturnDefault("POSTGRES_PASSWORD", "JDSrOhOwuaMUeG03DDcXAfYkczrwHoNP"))
	c.PostgresUser = cast.ToString(getOrReturnDefault("POSTGRES_USER", "order_service"))

	c.LogLevel = cast.ToString(getOrReturnDefault("LOG_LEVEL", "debug"))
	c.RPCPort = cast.ToString(getOrReturnDefault("RPC_PORT", ":8070"))

	c.RedisHost = cast.ToString(getOrReturnDefault("REDIS_HOST", "localhost"))
	c.RedisPort = cast.ToInt(getOrReturnDefault("REDIS_PORT", 6379))
	c.RedisPassword = cast.ToString(getOrReturnDefault("REDIS_PASSWORD", ""))

	c.CartServiceHost = cast.ToString((getOrReturnDefault("CART_SERVICE_HOST", "localhost")))
	c.CartServicePort = cast.ToString((getOrReturnDefault("CART_GRPC_PORT", "8003")))

	c.InventoryServiceHost = cast.ToString((getOrReturnDefault("INVENTORY_SERVICE_HOST", "localhost")))
	c.InventoryServicePort = cast.ToString((getOrReturnDefault("INVENTORY_GRPC_PORT", "8004")))

	c.KafkaHost = cast.ToString((getOrReturnDefault("KAFKA_HOST", "100.117.251.100")))
	c.KafkaPort = cast.ToString((getOrReturnDefault("KAFKA_PORT", "10424")))
	c.KafkaSaslMechanism = cast.ToString(getOrReturnDefault("KAFKA_SASL_MECHANISM", "PLAIN"))
	c.KafkaSecProtocol = cast.ToString(getOrReturnDefault("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"))
	c.KafkaUsername = cast.ToString(getOrReturnDefault("KAFKA_USERNAME", "user1"))
	c.KafkaPassword = cast.ToString(getOrReturnDefault("KAFKA_PASSWORD", "iqt8Gzo83B"))

	c.CDN = cast.ToString(getOrReturnDefault("CDN", "https://test.cdn.delever.uz/delever/"))

	c.MinioEndpoint = cast.ToString(getOrReturnDefault("MINIO_ENDPOINT", "cdn.delever.uz"))
	c.MinioAccessKeyID = cast.ToString(getOrReturnDefault("MINIO_ACCESS_KEY_ID", "2wjyybzuy3g4ednkmpgmhczzdvfbk87d"))
	c.MinioSecretAccesKey = cast.ToString(getOrReturnDefault("MINIO_SECRET_KEY_ID", "tgetjnczdxx9engvkthsy8cy8p25yqmz"))
	c.MaxConnections = cast.ToInt(getOrReturnDefault("MAX_CONNECTIONS", 5))
	return c
}

func getOrReturnDefault(key string, defaultValue interface{}) interface{} {
	if os.Getenv(key) == "" {
		return defaultValue
	}
	return os.Getenv(key)
}
