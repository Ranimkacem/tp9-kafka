const { Kafka } = require('kafkajs');
const pool = require('./db');

const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({
  groupId: 'test-group',
});

const topicName = 'test-topic';

const run = async () => {

  await consumer.connect();

  await consumer.subscribe({
    topic: topicName,
    fromBeginning: true,
  });

  await consumer.run({

    eachMessage: async ({ topic, partition, message }) => {

      const value = message.value.toString();

      const data = JSON.parse(value);

      console.log('Message reçu :', data);

      await pool.query(
        `
        INSERT INTO kafka_messages
        (topic, partition, offset_value, message_key, payload)
        VALUES ($1, $2, $3, $4, $5)
        `,
        [
          topic,
          partition,
          message.offset,
          message.key.toString(),
          data,
        ]
      );

      console.log('Message sauvegardé dans PostgreSQL');

    },

  });

};

run().catch(console.error);