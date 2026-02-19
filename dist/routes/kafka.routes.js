"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = require("express");
const kafka_controller_1 = require("../controllers/kafka.controller");
const router = (0, express_1.Router)();
const kafkaController = new kafka_controller_1.KafkaController();
router.get('/:groupId/:topic', kafkaController.getLagReport);
exports.default = router;
//# sourceMappingURL=kafka.routes.js.map