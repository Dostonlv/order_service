// pkg/kafka/admin.go
package kafka

import (
	"fmt"

	"github.com/IBM/sarama"
)

func CreateTopicsIfNotExist(brokers []string, topics []string) error {
	cfg := sarama.NewConfig()
	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		return fmt.Errorf("kafka.CreateTopics: %w", err)
	}
	defer admin.Close()

	existing, err := admin.ListTopics()
	if err != nil {
		return fmt.Errorf("kafka.ListTopics: %w", err)
	}

	for _, topic := range topics {
		if _, ok := existing[topic]; ok {
			continue
		}

		err := admin.CreateTopic(topic, &sarama.TopicDetail{
			NumPartitions:     3,
			ReplicationFactor: 1,
		}, false)
		if err != nil {
			return fmt.Errorf("kafka.CreateTopic %s: %w", topic, err)
		}
	}
	return nil
}
