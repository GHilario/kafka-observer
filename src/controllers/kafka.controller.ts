import { Request, Response } from 'express';
import { KafkaService } from '../services/kafka.service';

export class KafkaController {
  private kafkaService: KafkaService;

  constructor() {
    this.kafkaService = new KafkaService();
  }

  /**
   * GET /monitor/:groupId/:topic
   */
  public getLagReport = async (req: Request, res: Response): Promise<void> => {
    const { groupId, topic } = req.params as { groupId?: string; topic?: string };

    if (!groupId || !topic) {
      res.status(400).json({ error: 'GroupId e Topic são obrigatórios.' });
      return;
    }

    try {
      const report = await this.kafkaService.getDiagnostics(groupId, topic);
      res.json(report);
    } catch (error: any) {
      res.status(500).json({ 
        message: 'Erro ao buscar diagnósticos do Kafka', 
        error: error.message 
      });
    }
  };
}