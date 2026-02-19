"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.KafkaController = void 0;
const kafka_service_1 = require("../services/kafka.service");
class KafkaController {
    constructor() {
        /**
         * GET /monitor/:groupId/:topic
         */
        this.getLagReport = async (req, res) => {
            const { groupId, topic } = req.params;
            if (!groupId || !topic) {
                res.status(400).json({ error: 'GroupId e Topic são obrigatórios.' });
                return;
            }
            try {
                const report = await this.kafkaService.getDiagnostics(groupId, topic);
                res.json(report);
            }
            catch (error) {
                res.status(500).json({
                    message: 'Erro ao buscar diagnósticos do Kafka',
                    error: error.message
                });
            }
        };
        this.kafkaService = new kafka_service_1.KafkaService();
    }
}
exports.KafkaController = KafkaController;
//# sourceMappingURL=kafka.controller.js.map