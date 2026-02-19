import { Kafka, Partitioners } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'kafta-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer({ 
  createPartitioner: Partitioners.LegacyPartitioner 
});

async function sendKafta() {
  await producer.connect();
  console.log('🚀 Produtor Online');

  const message = {
    id: Math.floor(Math.random() * 1000),
    sabor: 'Kafta Recheada',
    status: 'PENDENTE',
    timestamp: new Date().toISOString()
  };

  await producer.send({
    topic: 'pedidos-kafta',
    messages: [
      { value: JSON.stringify(message) }
    ],
  });

  console.log('✅ Mensagem enviada:', message);
  await producer.disconnect();
}

sendKafta().catch(console.error);