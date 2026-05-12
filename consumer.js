const { Kafka } = require('kafkajs');
const pool = require('./db');
require('dotenv').config();

const kafka = new Kafka({
  clientId: 'tp9-consumer',
brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'test-group' });
const topic = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  await consumer.connect();
  console.log('Consommateur connecte a Kafka');

  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const key    = message.key?.toString();
      const value  = message.value?.toString();
      const offset = message.offset;

      console.log({ topic, partition, offset, key, value });

      try {
        const payload = JSON.parse(value);

        await pool.query(
          `INSERT INTO kafka_messages (topic, partition, "offset", key, payload)
           VALUES ($1, $2, $3, $4, $5)`,
          [topic, partition, offset, key, payload]
        );

        console.log('Message sauvegarde en base de donnees id partition:', partition);
      } catch (err) {
        console.error('Erreur insertion DB:', err.message);
      }
    },
  });
};

run().catch(console.error);