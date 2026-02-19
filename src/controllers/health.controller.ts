import { Request, Response } from 'express';
import { getHealthStatus } from '../services/health.service';

export const healthCheck = (req: Request, res: Response): void => {
  const status = getHealthStatus();
  res.status(200).json(status);
};
