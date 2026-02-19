import { HealthStatus } from '../models/health.model';

export const getHealthStatus = (): HealthStatus => {
  return {
    status: 'ok',
    timestamp: new Date().toISOString(),
    uptime: process.uptime(),
  };
};
