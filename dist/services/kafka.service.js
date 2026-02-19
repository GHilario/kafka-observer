"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.KafkaService = void 0;
const kafkajs_1 = require("kafkajs");
class KafkaService {
    constructor() {
        this.kafka = new kafkajs_1.Kafka({
            clientId: 'kafta-monitor-api',
            brokers: process.env.KAFKA_BROKERS?.split(',') || ['localhost:9092'],
        });
        this.admin = this.kafka.admin();
    }
    async getDiagnostics(groupId, topic) {
        console.log('Fetching diagnostics for groupId:', groupId, 'topic:', topic);
        await this.admin.connect();
        try {
            const [consumerOffsets, topicOffsets] = await Promise.all([
                this.admin.fetchOffsets({ groupId, topics: [topic] }),
                this.admin.fetchTopicOffsets(topic),
            ]);
            const partitionStats = [];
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
        }
        finally {
            await this.admin.disconnect();
        }
    }
    async calculateTimeWaiting(topic, partition, currentOffset) {
        return 1000;
        const tempConsumer = this.kafka.consumer({ groupId: `monitor-temp-${Date.now()}` });
        await tempConsumer.connect();
        try {
            console.log('Calculating time waiting for topic:', topic, 'partition:', partition, 'currentOffset:', currentOffset);
            await tempConsumer.subscribe({ topic, fromBeginning: true });
            // Aponta para a próxima mensagem que deveria ser consumida
            console.log('Seeking to offset:', currentOffset + 1);
            tempConsumer.seek({ topic, partition, offset: (currentOffset + 1).toString() });
            let messageTimestamp;
            console.log('Running temporary consumer to fetch message timestamp...');
            // Consome apenas uma mensagem para pegar o timestamp
            await tempConsumer.run({
                eachMessage: async ({ message }) => {
                    console.log('Message received:', message);
                    messageTimestamp = message.timestamp;
                    throw new Error('STOP_FETCH'); // Gambiarra para parar o consumo após a primeira
                },
            }).catch(e => { if (e.message !== 'STOP_FETCH')
                throw e; });
            console.log('Message timestamp:', messageTimestamp);
            return messageTimestamp ? Date.now() - parseInt(messageTimestamp) : 0;
        }
        catch (err) {
            console.error('Error calculating time waiting:', err);
            return 0;
        }
        finally {
            console.log('Disconnecting temporary consumer...');
            await tempConsumer.disconnect();
        }
    }
}
exports.KafkaService = KafkaService;
//# sourceMappingURL=kafka.service.js.map