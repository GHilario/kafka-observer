"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.healthCheck = void 0;
const health_service_1 = require("../services/health.service");
const healthCheck = (req, res) => {
    const status = (0, health_service_1.getHealthStatus)();
    res.status(200).json(status);
};
exports.healthCheck = healthCheck;
//# sourceMappingURL=health.controller.js.map