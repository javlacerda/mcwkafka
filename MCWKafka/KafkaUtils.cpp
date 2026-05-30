/*
** MCWKafka - Omnis / Apache Kafka integration
** KafkaUtils.cpp - Utility functions related to the rdkafka library.
*/

#include <librdkafka/rdkafka.h>

/*
** Called when Omnis disconnects. 
** Wait up to 10secs for the destruction of all internal objects of the rdkafka library.
*/
void kafkaWaitDestroyed()
{
   int cycles = 10;
   while (cycles-- > 0 && rd_kafka_wait_destroyed(10000) == -1);
}
