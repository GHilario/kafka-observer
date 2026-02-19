import { Router } from 'express';
import { KafkaController } from '../controllers/kafka.controller';

const router = Router();
const kafkaController = new KafkaController();

router.get('/:groupId/:topic', kafkaController.getLagReport);

export default router;
