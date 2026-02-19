import { Kafka, Admin } from 'kafkajs';

export interface PartitionStats {
  partition: number;
  currentOffset: number;
  highWatermark: number;
  lag: number;
  timeWaitingMs: number;
  isStuck: boolean;
}

export class KafkaService {
  private admin: Admin;
  private kafka: Kafka;

  constructor() {
    this.kafka = new Kafka({
      clientId: 'kafta-monitor-api',
      brokers: process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'],
    });
    this.admin = this.kafka.admin();
  }

  async getDiagnostics(groupId: string, topic: string) {
    console.log('Fetching diagnostics for groupId:', groupId, 'topic:', topic);
    await this.admin.connect();

    try {
      const [consumerOffsets, topicOffsets] = await Promise.all([
        this.admin.fetchOffsets({ groupId, topics: [topic] }),
        this.admin.fetchTopicOffsets(topic),
      ]);

      const partitionStats: PartitionStats[] = [];

      for (const tOffset of topicOffsets) {
        const pId = tOffset.partition;
        const high = parseInt(tOffset.high);
        const consumerP = consumerOffsets[0].partitions.find(p => p.partition === pId);
        const current = consumerP ? parseInt(consumerP.offset) : 0;
        
        const lag = high - current;
        let timeWaitingMs = 0;

        if (lag > 0) {
          console.log('Calculating time waiting for partition:', pId, 'with lag:', lag);
          timeWaitingMs = await this.calculateTimeWaiting(topic, pId, current);
        }

        partitionStats.push({
          partition: pId,
          currentOffset: current,
          highWatermark: high,
          lag: lag < 0 ? 0 : lag,
          timeWaitingMs,
          isStuck: lag > 0 && timeWaitingMs > 30000, // Exemplo: 30 segundos parado
        });
      }

      return {
        groupId,
        topic,
        timestamp: new Date().toISOString(),
        totalLag: partitionStats.reduce((acc, p) => acc + p.lag, 0),
        partitions: partitionStats,
      };
    } finally {
      await this.admin.disconnect();
    }
  }

  private async calculateTimeWaiting(topic: string, partition: number, currentOffset: number): Promise<number> {
    return new Promise(async (resolve) => {
      const tempConsumer = this.kafka.consumer({ groupId: `monitor-temp-${Date.now()}` });
      let settled = false;

      const finish = async (value: number) => {
        if (settled) return;
        settled = true;
        resolve(value);
        await tempConsumer.disconnect().catch(() => {});
      };

      const timeout = setTimeout(() => finish(0), 10000);

      try {
        await tempConsumer.connect();
        await tempConsumer.subscribe({ topic, fromBeginning: false });

        await tempConsumer.run({
          eachMessage: async ({ message }) => {
            clearTimeout(timeout);
            const timeWaiting = message.timestamp ? Date.now() - parseInt(message.timestamp) : 0;
            await finish(timeWaiting);
          },
        });

        // seek deve ser chamado APÓS run()
        tempConsumer.seek({ topic, partition, offset: currentOffset.toString() });
      } catch (err) {
        clearTimeout(timeout);
        await finish(0);
      }
    });
  }
}