import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'kafta-consumer-service',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'grupo-churrascaria' });

async function startEating() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'pedidos-kafta', fromBeginning: true });

  console.log('🍽️ Consumidor aguardando pedidos...');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const prefix = `[Partição ${partition} | Offset ${message.offset}]`;
      const payload = message.value?.toString();
      
      console.log(`${prefix} Nova mensagem recebida:`, JSON.parse(payload || '{}'));
      
      // Aqui você simularia o processamento (ACK)
      console.log('✅ ACK: Mensagem processada com sucesso.');
    },
  });
}

startEating().catch(console.error);